"""
Hostinger VPS 24/7 Port 5061 Cycle-8 Alpha Hybrid Multi-Broker Live Daemon — Port 5061
=======================================================================================
Locked 3-Asset Cycle-8 Strategy Brain (100% Backtest-to-Live Parity) with Multi-Broker Fan-Out:
  - ETHUSD Cycle-8 V4 (`EX_CRYPTO_V4`: 0.55%–1.60% SL, TP1 30% @ 1.60R, TP2 70% @ 4.00R, Deep Ratchet + 1.50x ATR Trail)
  - XAUTUSD Cycle-8 V3 (`EX_BASE_C8`/`EX_SCALP_C8`: $10.5–$32 SL, TP1 @ 1.55R/1.20R, TP2 @ 3.80R/2.25R, 7200s Pod CD)
  - BTCUSD Cycle-8 V4 (`EX_BTC_SWING_V4`: 0.65%–2.00% SL, TP1 40% @ 1.60R, TP2 60% @ 2.80R, Chop<55 + VZ<3 + ML Gate)
  - Shared Canonical Preset SL, Preset TP1, Preset TP2 & Closed-1m Trailing SL Across ALL Delta Accounts
  - Pure Python 3 Stdlib (0 numpy/pandas dependencies on VPS)
"""

import os
import re
import sys
import time
import math
import heapq
import json
import hmac
import hashlib
import secrets
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from http.cookies import SimpleCookie
from urllib.parse import urlparse, parse_qs
from typing import Dict, Any, List, Optional, Tuple
import urllib.request
import urllib.error

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

ENV_PATH = os.path.join(BASE_DIR, ".env")
MULTIBROKER_JOURNAL_PATH = os.path.join(BASE_DIR, "live_journal_port5061.json")
MULTIBROKER_CONFIG_PATH = os.path.join(BASE_DIR, "port5061_runtime_config.json")
FROZEN_MODELS_PATH = os.path.join(BASE_DIR, "unified_frozen_models.json")
C8_NCP_MODELS_PATH = os.path.join(BASE_DIR, "c8_ncp_frozen_models.json")
L2_1M_HISTORY_PATH = os.path.join(BASE_DIR, "l2_1m_history.jsonl")
JOURNAL_VERSION = 6
DELTA_GST_MULT = 1.18
USD_TO_INR = float(os.getenv("USD_TO_INR", "90.0"))
TG_DIVIDER = "────────────────────"

PAIRS = ("XAUTUSD", "BTCUSD", "ETHUSD")
BROKER_TYPES = ("DELTA", "PICKMYTRADE", "WEBHOOK", "MT5_API", "TRADOVATE_API")
SIZING_MODES = ("FIXED_LOT", "RISK_USD", "MAX_RISK_USD")
DELTA_ENTRY_MODES = ("MAKER_CHASER", "MARKET")
IST_OFFSET = timedelta(hours=5, minutes=30)

SPECIALIST_COOLDOWN_SECS: Dict[str, Dict[str, int]] = {
    "XAUTUSD": {"1m": 2700, "5m": 1800, "15m": 2700, "30m": 3600, "1h": 3600},
    "BTCUSD":  {"1m": 5400, "5m": 3600, "15m": 900,  "30m": 3600, "1h": 3600},
    "ETHUSD":  {"1m": 1800, "5m": 900,  "15m": 1800, "30m": 3600, "1h": 3600},
}

PAIR_SPECS: Dict[str, Dict[str, Any]] = {
    "XAUTUSD": {
        "symbol": "XAUTUSD",
        "short": "GOLD",
        "product_id": 131253,
        "lot_size": 0.001,
        "maker_fee": 0.0001,
        "taker_fee": 0.0001,
        "default_spread": 0.15,
        "max_spread": 0.85,
        "sl_min": 10.50,
        "sl_max": 32.00,
        "post_loss_cd_secs": 3600,
        "pod_loss_cd_secs": 7200,
        "max_pa_sls_per_day": 2,
        "max_l2_sls_per_day": 2,
    },
    "BTCUSD": {
        "symbol": "BTCUSD",
        "short": "BTC",
        "product_id": 27,
        "lot_size": 0.001,
        "maker_fee": 0.0002,
        "taker_fee": 0.0005,
        "default_spread": 4.50,
        "max_spread": 25.00,
        "sl_min": 400.0,
        "sl_max": 2500.0,
        "sl_min_pct": 0.0065,
        "sl_max_pct": 0.0200,
        "post_loss_cd_secs": 3600,
        "pod_loss_cd_secs": 5400,
        "max_pa_sls_per_day": 3,
        "max_l2_sls_per_day": 2,
    },
    "ETHUSD": {
        "symbol": "ETHUSD",
        "short": "ETH",
        "product_id": 3136,
        "lot_size": 0.01,
        "maker_fee": 0.0002,
        "taker_fee": 0.0005,
        "default_spread": 0.35,
        "max_spread": 1.25,
        "sl_min": 12.0,
        "sl_max": 80.0,
        "sl_min_pct": 0.0055,
        "sl_max_pct": 0.0160,
        "post_loss_cd_secs": 3600,
        "pod_loss_cd_secs": 5400,
        "max_pa_sls_per_day": 2,
        "max_l2_sls_per_day": 2,
    },
}

C8_EX_CONFIGS: Dict[str, Dict[str, Any]] = {
    "ETH_CRYPTO_V4": {
        "be_r": 0.95, "be_lock": 0.22, "tp1_r": 1.60, "tp1_w": 0.30, "tp2_r": 4.00,
        "trail_start_r": 1.65, "trail_atr_m": 1.50, "max_hold_m": 600, "max_hold_ext_m": 1440,
        "ext_cond": "tp1_filled", "sl_atr_m": 2.10, "deep1_r": 2.10, "deep1_lock": 1.30,
        "deep2_r": 3.00, "deep2_lock": 2.15, "deep_trail_atr_m": 1.10,
    },
    "GOLD_BASE_C8": {
        "be_r": 0.78, "be_lock": 0.20, "tp1_r": 1.55, "tp1_w": 0.40, "tp2_r": 3.80,
        "trail_start_r": 1.60, "trail_atr_m": 1.45, "max_hold_m": 510, "max_hold_ext_m": 720,
        "ext_cond": "tp1_filled", "sl_atr_m": 1.80, "sl_min": 11.0, "sl_max": 32.0,
        "deep1_r": 2.15, "deep1_lock": 1.30, "deep2_r": 2.85, "deep2_lock": 2.00,
        "deep_trail_atr_m": 1.05,
    },
    "GOLD_SCALP_C8": {
        "be_r": 0.65, "be_lock": 0.18, "tp1_r": 1.20, "tp1_w": 0.60, "tp2_r": 2.25,
        "trail_start_r": 1.30, "trail_atr_m": 1.15, "max_hold_m": 300, "max_hold_ext_m": 300,
        "ext_cond": "none", "sl_atr_m": 1.70, "sl_min": 10.5, "sl_max": 28.0,
        "deep1_r": 2.15, "deep1_lock": 1.30, "deep2_r": 2.85, "deep2_lock": 2.00,
        "deep_trail_atr_m": 1.15,
    },
    "BTC_SWING_V4": {
        "be_r": 0.95, "be_lock": 0.22, "tp1_r": 1.60, "tp1_w": 0.40, "tp2_r": 2.80,
        "trail_start_r": 1.65, "trail_atr_m": 1.35, "max_hold_m": 720, "max_hold_ext_m": 1440,
        "ext_cond": "tp1_filled", "sl_atr_m": 2.10, "deep1_r": 2.10, "deep1_lock": 1.30,
        "deep2_r": 3.00, "deep2_lock": 2.15, "deep_trail_atr_m": 1.10,
    },
}

GOLD_MAX_DAILY_TRADES = 10
GOLD_MAX_DAILY_LOSS_BASE_USD = 28.0


def cme_gold_entry_ok(dow: int, hm_utc: int) -> bool:
    """Exact CME/Prop Gold entry hours from backtest_gold_prop_accounts.cme_entry_ok."""
    if dow == 5:
        return False
    if dow == 6 and hm_utc < (22 * 60 + 15):
        return False
    if dow == 4 and hm_utc > (20 * 60 + 30):
        return False
    if (20 * 60 + 50) <= hm_utc < (22 * 60 + 10):
        return False
    return True

DEFAULT_PAIR_CONFIGS_BY_BROKER: Dict[str, Dict[str, Dict[str, Any]]] = {
    "DELTA": {
        "XAUTUSD": {"enabled": True, "symbol": "XAUTUSD", "lots": 100.0, "point_value": 0.001, "tick_size": 0.01},
        "BTCUSD":  {"enabled": True, "symbol": "BTCUSD",  "lots": 10.0,  "point_value": 0.001, "tick_size": 0.50},
        "ETHUSD":  {"enabled": True, "symbol": "ETHUSD",  "lots": 10.0,  "point_value": 0.01,  "tick_size": 0.05},
    },
    "PICKMYTRADE": {
        "XAUTUSD": {"enabled": True, "symbol": "MGC1!", "lots": 1.0, "point_value": 10.0, "tick_size": 0.10},
        "BTCUSD":  {"enabled": True, "symbol": "MBT1!", "lots": 1.0, "point_value": 0.10, "tick_size": 5.00},
        "ETHUSD":  {"enabled": True, "symbol": "MET1!", "lots": 1.0, "point_value": 0.10, "tick_size": 0.50},
    },
    "TRADOVATE_API": {
        "XAUTUSD": {"enabled": True, "symbol": "MGCG7", "lots": 1.0, "point_value": 10.0, "tick_size": 0.10},
        "BTCUSD":  {"enabled": True, "symbol": "MBTF7", "lots": 1.0, "point_value": 0.10, "tick_size": 5.00},
        "ETHUSD":  {"enabled": True, "symbol": "METF7", "lots": 1.0, "point_value": 0.10, "tick_size": 0.50},
    },
    "MT5_API": {
        "XAUTUSD": {"enabled": True, "symbol": "GOLD",   "lots": 0.01, "point_value": 100.0, "tick_size": 0.01},
        "BTCUSD":  {"enabled": True, "symbol": "BTCUSD", "lots": 0.01, "point_value": 1.0,   "tick_size": 0.01},
        "ETHUSD":  {"enabled": True, "symbol": "ETHUSD", "lots": 0.01, "point_value": 1.0,   "tick_size": 0.01},
    },
    "WEBHOOK": {
        "XAUTUSD": {"enabled": True, "symbol": "MGC1!",  "lots": 1.0, "point_value": 10.0, "tick_size": 0.10},
        "BTCUSD":  {"enabled": True, "symbol": "BTCUSD", "lots": 1.0, "point_value": 0.10, "tick_size": 0.50},
        "ETHUSD":  {"enabled": True, "symbol": "ETHUSD", "lots": 1.0, "point_value": 0.10, "tick_size": 0.05},
    },
}


def sanitize_broker_symbol(raw: Any, fallback: str = "") -> str:
    """Strips invisible Unicode bidi/zero-width chars (e.g. U+2066/U+2069 pasted from MT5)."""
    cleaned = "".join(ch for ch in str(raw or "") if 33 <= ord(ch) <= 126)
    return cleaned or fallback


def normalize_pair_configs(
    raw_pc: Any,
    broker_type: str,
    enabled_pairs_fallback: Optional[List[str]] = None,
) -> Dict[str, Dict[str, Any]]:
    btype = str(broker_type or "DELTA").upper()
    if btype not in DEFAULT_PAIR_CONFIGS_BY_BROKER:
        btype = "DELTA"
    defaults = DEFAULT_PAIR_CONFIGS_BY_BROKER[btype]
    raw_dict = raw_pc if isinstance(raw_pc, dict) else {}
    out: Dict[str, Dict[str, Any]] = {}
    for sym in PAIRS:
        base = dict(defaults[sym])
        item = raw_dict.get(sym) if isinstance(raw_dict.get(sym), dict) else {}
        if "enabled" in item:
            en = bool(item["enabled"])
        elif isinstance(enabled_pairs_fallback, list):
            en = sym in enabled_pairs_fallback
        else:
            en = bool(base["enabled"])
        b_sym = sanitize_broker_symbol(item.get("symbol"), base["symbol"])
        try:
            lots_v = float(item.get("lots", base["lots"]))
        except Exception:
            lots_v = float(base["lots"])
        if lots_v <= 0:
            lots_v = float(base["lots"])
        try:
            pv_v = float(item.get("point_value", base["point_value"]))
        except Exception:
            pv_v = float(base["point_value"])
        if pv_v <= 0:
            pv_v = float(base["point_value"])
        try:
            tk_v = float(item.get("tick_size", base["tick_size"]))
        except Exception:
            tk_v = float(base["tick_size"])
        if tk_v <= 0:
            tk_v = float(base["tick_size"])
        try:
            lev_v = int(float(item.get("leverage", 0) or 0))
        except Exception:
            lev_v = 0
        if lev_v < 0 or lev_v > 200:
            lev_v = 0
        out[sym] = {
            "enabled": en,
            "symbol": b_sym,
            "lots": round(lots_v, 4),
            "point_value": round(pv_v, 6),
            "tick_size": round(tk_v, 6),
            "leverage": lev_v,
        }
    return out


def round_to_tick(price: float, tick_size: float) -> float:
    tk = float(tick_size) if tick_size and tick_size > 0 else 0.01
    steps = round(float(price) / tk)
    val = steps * tk
    dec = 2
    if tk < 0.01:
        dec = 4
    elif tk >= 1.0:
        dec = 2
    return round(val, dec)


def fmt_qty_json(qty: float) -> Any:
    q = float(qty)
    if abs(q - round(q)) < 1e-6:
        return int(round(q))
    return round(q, 2)


def load_frozen_models() -> Dict[str, Any]:
    """Load frozen In-Sample DAVID k-NN memory banks, vol_caps, and routers (pure stdlib JSON)."""
    if not os.path.exists(FROZEN_MODELS_PATH):
        print(f"[FROZEN MODELS] WARNING: {FROZEN_MODELS_PATH} not found; DAVID k-NN running in fallback mode.")
        return {}
    try:
        with open(FROZEN_MODELS_PATH, "r", encoding="utf-8") as f:
            raw = json.load(f)
        for sym in PAIRS:
            sd = raw.get(sym, {}).get("david")
            if isinstance(sd, dict):
                sd["feat_mean"] = tuple(float(x) for x in sd.get("feat_mean", []))
                sd["feat_std"] = tuple(float(x) for x in sd.get("feat_std", []))
                sd["long_vecs"] = [tuple(float(v) for v in row) for row in sd.get("long_vecs", [])]
                sd["long_outcomes"] = [(float(r[0]), float(r[1])) for r in sd.get("long_outcomes", [])]
                sd["short_vecs"] = [tuple(float(v) for v in row) for row in sd.get("short_vecs", [])]
                sd["short_outcomes"] = [(float(r[0]), float(r[1])) for r in sd.get("short_outcomes", [])]
        print(
            "[FROZEN MODELS] Loaded unified_frozen_models.json ("
            + ", ".join(
                f"{s}: L={len(raw.get(s, {}).get('david', {}).get('long_vecs', []))}/S={len(raw.get(s, {}).get('david', {}).get('short_vecs', []))}"
                for s in PAIRS
            )
            + ")"
        )
        return raw
    except Exception as e:
        print(f"[FROZEN MODELS] Load error: {e}")
        return {}


FROZEN_MODELS: Dict[str, Any] = load_frozen_models()
_DAVID_FALLBACK_WARNED: set = set()


def query_david_memory(symbol: str, raw_vec: List[float], direction: str) -> Tuple[float, float]:
    """Pure-Python replica of DavidExperienceMemory.query_memory using frozen 45-Twin IS vectors."""
    d_mod = FROZEN_MODELS.get(symbol, {}).get("david")
    if not isinstance(d_mod, dict) or not d_mod.get("feat_mean"):
        if symbol not in _DAVID_FALLBACK_WARNED:
            _DAVID_FALLBACK_WARNED.add(symbol)
            print(f"[DAVID {symbol}] Frozen memory missing; returning neutral baseline.")
        return 68.0, 2.4

    mean = d_mod["feat_mean"]
    std = d_mod["feat_std"]
    k = int(d_mod.get("k", 45))
    n_dim = len(mean)
    norm_v = tuple((float(raw_vec[j]) - mean[j]) / std[j] for j in range(n_dim))

    is_long = direction in ("BUY", "LONG")
    vecs = d_mod["long_vecs"] if is_long else d_mod["short_vecs"]
    outs = d_mod["long_outcomes"] if is_long else d_mod["short_outcomes"]
    if not vecs or not outs or len(outs) < k:
        return 0.0, 0.0

    dists = []
    for idx, row in enumerate(vecs):
        d2 = 0.0
        for j in range(n_dim):
            diff = row[j] - norm_v[j]
            d2 += diff * diff
        if d2 < 1e-9:
            d2 = 1e9
        dists.append((d2, idx))

    nearest = heapq.nsmallest(k, dists, key=lambda x: x[0])
    weights = []
    sum_w = 0.0
    for d2, idx in nearest:
        w = 1.0 / (math.sqrt(d2) + 0.35)
        weights.append((w, outs[idx]))
        sum_w += w

    win_w = 0.0
    pos_r = 0.0
    neg_r = 0.0
    for w_raw, (win_val, net_r) in weights:
        w = w_raw / sum_w
        if win_val > 0.5:
            win_w += w
            pos_r += w * (net_r if net_r > 0.1 else 0.1)
        else:
            neg_r += w * abs(net_r if net_r < -0.1 else -0.1)

    return round(win_w * 100.0, 2), round(pos_r / max(neg_r, 1e-4), 2)


BTC_DAY_SESSION_ROUTER: Dict[Tuple[int, str], Tuple[Tuple[str, float], Tuple[str, float]]] = {
    (0, "ASIA"): (("10:OMAR", 21.6), ("POD_MARCUS_SOPHIA", 4.85)),
    (0, "LONDON"): (("L2_COIL240_LIQ_TRAP", 8.8), ("L2_COIL_MACRO_SUPPLY_TRAP", 7.41)),
    (0, "NEW_YORK"): (("L2_COIL240_LIQ_TRAP", 2.27), ("L2_COIL120_JUDAS_TRAP", 1.46)),
    (1, "ASIA"): (("5:MAX", 7.98), ("10:OMAR", 2.75)),
    (1, "LONDON"): (("L2_COIL120_JUDAS_TRAP", 3.27), ("L2_COIL240_LIQ_TRAP", 1.56)),
    (1, "NEW_YORK"): (("10:OMAR", 1.93), ("L2_COIL120_JUDAS_TRAP", 0.28)),
    (2, "ASIA"): (("10:OMAR", 2.28), ("L2_COIL120_JUDAS_TRAP", 2.20)),
    (2, "LONDON"): (("L2_COIL120_JUDAS_TRAP", 1.41), ("5:MAX", 0.39)),
    (2, "NEW_YORK"): (("10:OMAR", 5.88), ("L2_COIL120_JUDAS_TRAP", 1.13)),
    (3, "ASIA"): (("7:DEREK", 3.24), ("L2_COIL120_JUDAS_TRAP", 1.23)),
    (3, "LONDON"): (("10:OMAR", 4.68), ("L2_COIL120_JUDAS_TRAP", 0.35)),
    (3, "NEW_YORK"): (("5:MAX", 16.69), ("L2_COIL120_JUDAS_TRAP", 7.62)),
    (4, "ASIA"): (("5:MAX", 1.67), ("L2_COIL120_JUDAS_TRAP", 0.93)),
    (4, "LONDON"): (("L2_COIL120_JUDAS_TRAP", 6.49), ("5:MAX", 6.20)),
    (4, "NEW_YORK"): (("L2_COIL240_LIQ_TRAP", 8.24), ("L2_COIL120_JUDAS_TRAP", 1.90)),
    (5, "ASIA"): (("L2_COIL120_JUDAS_TRAP", 3.47), ("10:OMAR", 0.86)),
    (5, "LONDON"): (("L2_COIL60_JUDAS_TRAP", 1.69), ("L2_COIL120_JUDAS_TRAP", 0.35)),
    (5, "NEW_YORK"): (("L2_COIL240_LIQ_TRAP", 0.34), ("L2_COIL120_JUDAS_TRAP", 0.0)),
    (6, "ASIA"): (("L2_COIL60_JUDAS_TRAP", 14.66), ("L2_COIL240_LIQ_TRAP", 1.70)),
    (6, "LONDON"): (("L2_DELTA_COIL_ABSORPTION", 1.72), ("L2_COIL120_JUDAS_TRAP", 0.26)),
    (6, "NEW_YORK"): (("L2_COIL120_JUDAS_TRAP", 1.87), ("L2_COIL240_LIQ_TRAP", 1.14)),
}

ETH_DAY_SESSION_ROUTER: Dict[Tuple[int, str], Tuple[Tuple[str, float], Tuple[str, float]]] = {
    (0, "ASIA"): (("L2_ABSORPTION_WALL_BOUNCE", 9.67), ("1:ALEX", 5.41)),
    (0, "LONDON"): (("8:ELENA", 3.90), ("L2_DELTA_SWEEP_TRAP", 2.56)),
    (0, "NEW_YORK"): (("L2_DELTA_SWEEP_TRAP", 2.54), ("L2_ABSORPTION_WALL_BOUNCE", 0.99)),
    (1, "ASIA"): (("2:MAYA", 4.11), ("L2_DELTA_SWEEP_TRAP", 0.60)),
    (1, "LONDON"): (("10:OMAR", 2.22), ("L2_DELTA_SWEEP_TRAP", 1.25)),
    (1, "NEW_YORK"): (("L2_CVD_DIVERGENCE_REV", 3.89), ("L2_ABSORPTION_WALL_BOUNCE", 3.07)),
    (2, "ASIA"): (("L2_CVD_DIVERGENCE_REV", 4.16), ("POD_MARCUS_SOPHIA", 2.82)),
    (2, "LONDON"): (("L2_ABSORPTION_WALL_BOUNCE", 3.14), ("L2_DELTA_SWEEP_TRAP", 0.34)),
    (2, "NEW_YORK"): (("10:OMAR", 20.61), ("L2_ABSORPTION_WALL_BOUNCE", 0.93)),
    (3, "ASIA"): (("L2_CVD_DIVERGENCE_REV", 2.43), ("L2_ABSORPTION_WALL_BOUNCE", 1.97)),
    (3, "LONDON"): (("POD_MARCUS_SOPHIA", 5.06), ("L2_CVD_DIVERGENCE_REV", 1.43)),
    (3, "NEW_YORK"): (("L2_ABSORPTION_WALL_BOUNCE", 23.62), ("10:OMAR", 2.53)),
    (4, "ASIA"): (("L2_CVD_DIVERGENCE_REV", 7.50), ("L2_DELTA_SWEEP_TRAP", 0.23)),
    (4, "LONDON"): (("L2_DELTA_SWEEP_TRAP", 2.12), ("L2_ABSORPTION_WALL_BOUNCE", 1.53)),
    (4, "NEW_YORK"): (("L2_ABSORPTION_WALL_BOUNCE", 2.00), ("L2_DELTA_SWEEP_TRAP", 1.24)),
    (5, "ASIA"): (("8:ELENA", 1.52), ("L2_ABSORPTION_WALL_BOUNCE", 0.52)),
    (5, "LONDON"): (("10:OMAR", 1.79), ("L2_DELTA_SWEEP_TRAP", 1.42)),
    (5, "NEW_YORK"): (("L2_ABSORPTION_WALL_BOUNCE", 2.02), ("L2_DELTA_SWEEP_TRAP", 0.81)),
    (6, "ASIA"): (("10:OMAR", 1.53), ("L2_DELTA_SWEEP_TRAP", 0.65)),
    (6, "LONDON"): (("L2_ABSORPTION_WALL_BOUNCE", 1.16), ("L2_CVD_DIVERGENCE_REV", 1.08)),
    (6, "NEW_YORK"): (("10:OMAR", 3.18), ("L2_DELTA_SWEEP_TRAP", 0.23)),
}

BTC_COIL_CORE_AGENTS = {
    "L2_COIL60_JUDAS_TRAP",
    "L2_COIL_MACRO_SUPPLY_TRAP",
    "L2_COIL240_LIQ_TRAP",
    "L2_DELTA_COIL_ABSORPTION",
}
BTC_COIL_TRAP_AGENTS = BTC_COIL_CORE_AGENTS | {"L2_COIL120_JUDAS_TRAP"}

PLAYBOOK_MAP: Dict[str, Tuple[str, str, int]] = {
    "2:MAYA": ("5:LEO", "LEO_SWEEP_TRAP", 5),
    "6:SOPHIA": ("5:LEO", "LEO_KILLZONE_SWEEP", 4),
    "9:SAM": ("5:LEO", "LEO_LIQUIDITY_TRAP", 4),
    "7:DEREK": ("6:KAI", "KAI_SMC_OTE_TREND", 5),
    "4:NINA": ("6:KAI", "KAI_FVG_SMC", 4),
    "8:ELENA": ("9:ELENA", "ELENA_VWAP_WICK_REV", 5),
    "11:LIAM": ("9:ELENA", "ELENA_VWAP_VSA_POCKET", 5),
    "5:MAX": ("7:NINA", "NINA_RANGE_BOX_FADE", 4),
    "3:MARCUS": ("8:MAX", "MAX_BOX_BREAKOUT", 4),
    "10:OMAR": ("8:MAX", "MAX_DELTA_MOMENTUM", 5),
    "1:ALEX": ("8:MAX", "MAX_EMA_TECH", 3),
    "POD_MARCUS_SOPHIA": ("8:MAX", "MAX_BOX_BREAKOUT", 5),
    "POD_MAYA_SAM": ("5:LEO", "LEO_LIQUIDITY_TRAP", 5),
    "POD_MAYA_LIAM": ("9:ELENA", "ELENA_VWAP_VSA_POCKET", 5),
    "POD_SOPHIA_LIAM": ("9:ELENA", "ELENA_VWAP_VSA_POCKET", 4),
    "POD_DEREK_OMAR": ("6:KAI", "KAI_SMC_OTE_TREND", 5),
    "POD_NINA_MARCUS": ("6:KAI", "KAI_FVG_BOS_RETEST", 4),
    "L2_COIL60_JUDAS_TRAP": ("5:LEO", "BTC_COIL60_JUDAS_TRAP", 6),
    "L2_COIL_MACRO_SUPPLY_TRAP": ("6:KAI", "BTC_COIL_MACRO_SUPPLY_TRAP", 6),
    "L2_COIL240_LIQ_TRAP": ("11:SAM", "BTC_COIL240_LIQ_TRAP", 6),
    "L2_DELTA_COIL_ABSORPTION": ("11:SAM", "BTC_DELTA_COIL_ABSORPTION", 6),
    "L2_COIL120_JUDAS_TRAP": ("5:LEO", "BTC_COIL120_JUDAS_TRAP", 6),
    "L2_DELTA_SWEEP_TRAP": ("5:LEO", "L2_DELTA_SWEEP_TRAP", 6),
    "L2_CVD_DIVERGENCE_REV": ("4:OWEN", "L2_CVD_DIVERGENCE_REV", 6),
    "L2_ABSORPTION_WALL_BOUNCE": ("11:SAM", "L2_ABSORPTION_WALL_BOUNCE", 6),
    "L2_DELTA_DISPLACEMENT_MOM": ("8:MAX", "L2_DELTA_DISPLACEMENT_MOM", 6),
}


def now_ist() -> datetime:
    return datetime.now(timezone.utc) + IST_OFFSET


def fmt_ist_datetime(ts: Optional[float] = None) -> str:
    dt = (datetime.fromtimestamp(ts, tz=timezone.utc) if ts else datetime.now(timezone.utc)) + IST_OFFSET
    return dt.strftime("%Y-%m-%d %H:%M")


def fmt_ist_datetime_sec(ts: Optional[float] = None) -> str:
    dt = (datetime.fromtimestamp(ts, tz=timezone.utc) if ts else datetime.now(timezone.utc)) + IST_OFFSET
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def fmt_usd_inr_html(usd_val: float) -> str:
    v = float(usd_val)
    inr_v = v * USD_TO_INR
    usd_s = f"+${v:,.2f}" if v >= 0 else f"-${abs(v):,.2f}"
    inr_s = f"₹+{inr_v:,.2f}" if inr_v >= 0 else f"₹-{abs(inr_v):,.2f}"
    return f"{usd_s} USD ({inr_s} INR)"


def fmt_ist_date(ts: Optional[float] = None) -> str:
    dt = (datetime.fromtimestamp(ts, tz=timezone.utc) if ts else datetime.now(timezone.utc)) + IST_OFFSET
    return dt.strftime("%Y-%m-%d")


def mask_secret(val: str, prefix: str = "dk_") -> str:
    s = str(val or "").strip()
    if not s:
        return "not_configured"
    if len(s) <= 4:
        return f"{prefix}****"
    return f"{prefix}****{s[-4:]}"


def load_env_config() -> Dict[str, Any]:
    cfg: Dict[str, Any] = {
        "PORT": int(os.getenv("PORT5061", os.getenv("MULTIBROKER_PORT", os.getenv("PORT", "5062")))),
        "ADMIN_PASSWORD": os.getenv("ADMIN_PASSWORD", "admin123"),
        "DELTA_BASE_URL": os.getenv("DELTA_BASE_URL", "https://api.india.delta.exchange"),
        "DELTA_API_KEY": os.getenv("DELTA_API_KEY", ""),
        "DELTA_API_SECRET": os.getenv("DELTA_API_SECRET", ""),
        "DELTA_ACCOUNT_ID": os.getenv("DELTA_ACCOUNT_ID", ""),
        "LEVERAGE": int(os.getenv("LEVERAGE", "50")),
        "FIXED_RISK_USD": float(os.getenv("FIXED_RISK_USD", "5.0")),
        "TELEGRAM_BOT_TOKEN": os.getenv("TELEGRAM_BOT_TOKEN", ""),
        "TELEGRAM_CHAT_ID": os.getenv("TELEGRAM_CHAT_ID", ""),
        "TELEGRAM_DAILY_IST": os.getenv("TELEGRAM_DAILY_IST", "23:55"),
        "PUBLIC_JOURNAL_URL": os.getenv("PUBLIC_JOURNAL_URL", "http://62.72.31.29:5062/"),
        "INBOUND_WEBHOOK_TOKEN": os.getenv("INBOUND_WEBHOOK_TOKEN", ""),
    }
    if os.path.exists(ENV_PATH):
        try:
            with open(ENV_PATH, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#") and "=" in line:
                        k, v = line.split("=", 1)
                        k = k.strip()
                        val = v.strip().strip('"').strip("'")
                        if k in ("PORT", "PORT5061", "MULTIBROKER_PORT"):
                            cfg["PORT"] = int(val)
                        elif k == "LEVERAGE":
                            cfg["LEVERAGE"] = int(val)
                        elif k == "FIXED_RISK_USD":
                            cfg["FIXED_RISK_USD"] = float(val)
                        elif k in cfg:
                            cfg[k] = val
        except Exception:
            pass
    # Never collide with sibling ports (5050..5059) or Chromium ERR_UNSAFE_PORT SIP ports (5060, 5061)
    if cfg["PORT"] in (5050, 5055, 5056, 5057, 5058, 5059, 5060, 5061) and not os.getenv("FORCE_CUSTOM_PORT"):
        cfg["PORT"] = 5062
    if ":5061" in str(cfg.get("PUBLIC_JOURNAL_URL", "")):
        cfg["PUBLIC_JOURNAL_URL"] = str(cfg["PUBLIC_JOURNAL_URL"]).replace(":5061", f":{cfg['PORT']}")
    return cfg


ENV_CFG = load_env_config()



def blocked_by_round_wall(symbol: str, px: float, is_long: bool) -> bool:
    """Exact V1 P3 Round-Number Overhead/Underfoot Wall Veto."""
    p = float(px)
    if symbol == "XAUTUSD":
        step, wbuf = 100.0, 2.80
    elif symbol == "BTCUSD":
        step, wbuf = 1000.0, 42.0
    else:
        step, wbuf = 100.0, 1.75
    if is_long:
        nxt = math.ceil(p / step) * step
        return 0.0 < (nxt - p) <= wbuf
    prv = math.floor(p / step) * step
    return 0.0 < (p - prv) <= wbuf


def _count_distinct_touches(vals: List[float], level: float, tol: float, is_high: bool, min_sep: int = 12) -> int:
    cnt = 0
    last_i = -min_sep - 1
    for idx_v, v in enumerate(vals):
        hit = (v >= level - tol) if is_high else (v <= level + tol)
        if hit and (idx_v - last_i) >= min_sep:
            cnt += 1
            last_i = idx_v
    return cnt
SYMBOL_TICK_MAP: Dict[str, float] = {
    "XAUTUSD": 0.01,
    "BTCUSD": 0.50,
    "ETHUSD": 0.05,
}


def round_symbol_tick(symbol: str, px: float) -> float:
    tk = SYMBOL_TICK_MAP.get(symbol, 0.01)
    steps = round(float(px) / tk)
    return round(steps * tk, 2)


def front_run_htf_target(symbol: str, raw_target: float, direction: str) -> float:
    """17:ATLAS Institutional Round-Number & HTF Wall Front-Runner."""
    t = float(raw_target)
    if t <= 0:
        return 0.0
    is_long = direction in ("LONG", "BUY")
    if symbol == "XAUTUSD":
        buf = 1.80 if (abs(t - round(t / 50.0) * 50.0) <= 3.0) else 0.65
    elif symbol == "BTCUSD":
        buf = 65.0 if (abs(t - round(t / 1000.0) * 1000.0) <= 120.0) else 22.0
    else:
        buf = 2.40 if (abs(t - round(t / 50.0) * 50.0) <= 4.0) else 0.85
    adj = (t - buf) if is_long else (t + buf)
    return round_symbol_tick(symbol, adj)


class OwenCausalMacroFeed:
    """30s Background Causal Macro & Live Delta Lead-Lag Poller (Zero Lookahead, Staleness-Safe)."""
    def __init__(self):
        self.lock = threading.Lock()
        self.ext_z: Dict[str, Tuple[float, float]] = {}  # key -> (z_score, updated_ts)

    def _fetch_yahoo_5m_z(self, ticker: str) -> Optional[float]:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?interval=5m&range=2d"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 Port5061Macro/1.0"})
        try:
            with urllib.request.urlopen(req, timeout=5.0) as r:
                data = json.loads(r.read().decode("utf-8"))
            res = ((data.get("chart") or {}).get("result") or [None])[0]
            if not res:
                return None
            ts_list = res.get("timestamp") or []
            closes = (((res.get("indicators") or {}).get("quote") or [{}])[0]).get("close") or []
            now_s = int(time.time())
            # Strict +5m completion lag: only include 5m bars where bar_open + 300 <= now_s
            valid_c = [
                float(c_v)
                for t_v, c_v in zip(ts_list, closes)
                if c_v is not None and (int(t_v) + 300) <= now_s
            ]
            if len(valid_c) < 16:
                return None
            rets = [valid_c[i] - valid_c[i - 3] for i in range(max(3, len(valid_c) - 36), len(valid_c))]
            if len(rets) < 6:
                return None
            mu = sum(rets) / len(rets)
            sd = _sample_std(rets, mu) + 1e-8
            return max(-3.5, min(3.5, (rets[-1] - mu) / sd))
        except Exception:
            return None

    def poll_once(self):
        mapping = {
            "DXY": "DX-Y.NYB",
            "TNX": "%5ETNX",
            "OIL": "CL=F",
            "SIL": "SI=F",
            "NQF": "NQ=F",
        }
        now_f = time.time()
        for k, yf_sym in mapping.items():
            z = self._fetch_yahoo_5m_z(yf_sym)
            if z is not None:
                with self.lock:
                    self.ext_z[k] = (round(z, 3), now_f)

    def _get_z(self, key: str) -> float:
        with self.lock:
            item = self.ext_z.get(key)
        if not item:
            return 0.0
        z_val, ts_u = item
        # Staleness neutralizer: decay cleanly to 0.0 if external feed > 30 mins old (weekends/outages)
        if (time.time() - ts_u) > 1800.0:
            return 0.0
        return float(z_val)

    def _live_delta_z(self, symbol: str, lookback: int = 15) -> float:
        bars = list(HUB.markets[symbol].bars_1m)
        if len(bars) < lookback + 30:
            return 0.0
        closes = [float(b["close"]) for b in bars[-(lookback + 45):]]
        diffs = [closes[i] - closes[i - lookback] for i in range(lookback, len(closes))]
        if len(diffs) < 6:
            return 0.0
        mu = sum(diffs) / len(diffs)
        sd = _sample_std(diffs, mu) + 1e-8
        return max(-3.5, min(3.5, (diffs[-1] - mu) / sd))

    def get_owen_score(self, symbol: str) -> Tuple[float, bool]:
        dxy_z = self._get_z("DXY")
        tnx_z = self._get_z("TNX")
        oil_z = self._get_z("OIL")
        sil_z = self._get_z("SIL")
        nqf_z = self._get_z("NQF")
        btc_z = self._live_delta_z("BTCUSD", 15)
        eth_z = self._live_delta_z("ETHUSD", 15)

        if symbol == "XAUTUSD":
            oil_term = (-0.20 * oil_z) if (dxy_z > 0.6 and oil_z > 0.6) else (0.18 * oil_z)
            score = (-0.42 * dxy_z) + (-0.28 * tnx_z) + (0.22 * sil_z) + oil_term
            safe_haven = (nqf_z <= -1.6 and tnx_z <= -0.8)
            return round(score, 3), safe_haven
        if symbol == "BTCUSD":
            score = (0.35 * nqf_z) + (0.30 * eth_z) + (-0.20 * dxy_z) + (-0.15 * tnx_z)
            return round(score, 3), False
        # ETHUSD: 52% Live Delta BTC Lead-Lag + 28% NQ=F - 20% DXY
        score = (0.52 * btc_z) + (0.28 * nqf_z) + (-0.20 * dxy_z)
        return round(score, 3), False


OWEN_FEED = OwenCausalMacroFeed()


def stream_owen_macro_loop():
    time.sleep(3.0)
    while True:
        try:
            OWEN_FEED.poll_once()
        except Exception:
            pass
        time.sleep(30.0)


def compute_atlas_htf_and_liqbox(symbol: str, ctx: Dict[str, Any], owen_score: float = 0.0) -> Dict[str, Any]:
    """Exact V1 (P3_FULL_20YR_NO_HALFCUT) Causal Daily/Weekly S/R, Unbroken Daily Hammer/Star, 30m Engulfing & 5-Rule LiqBox."""
    m = HUB.markets[symbol]
    bars = list(m.bars_1m)
    c = float(ctx["c"])
    o = float(ctx["o"])
    h = float(ctx["h"])
    l = float(ctx["l"])
    atr5 = max(float(ctx["atr_5m"]), 1.50 if symbol == "XAUTUSD" else (40.0 if symbol == "BTCUSD" else 2.50))
    ts_val = int(ctx["bar_ts"])
    mins = int(ctx["mins"])
    utc_hr = int(ctx["utc_hr"])
    est_hr = int(ctx["est_hr"])
    dow = int(ctx["dow"])
    hm_utc = utc_hr * 60 + mins

    # 1. Causal Completed Daily & Weekly Buckets (22:00 UTC rollover on Gold, 00:00 UTC on Crypto)
    d_shift = 7200 if symbol == "XAUTUSD" else 0
    cur_day_b = ((ts_val + d_shift) // 86400) * 86400
    day_map: Dict[int, List[float]] = {}
    sess_min_low, sess_max_high = l, h
    for b in bars[-min(len(bars), 25000):]:
        bt = int(b.get("time", 0))
        bh_i, bl_i, bo_i, bc_i = float(b["high"]), float(b["low"]), float(b["open"]), float(b["close"])
        db = ((bt + d_shift) // 86400) * 86400
        if db < cur_day_b:
            rec = day_map.get(db)
            if rec is None:
                day_map[db] = [bo_i, bh_i, bl_i, bc_i]
            else:
                if bh_i > rec[1]:
                    rec[1] = bh_i
                if bl_i < rec[2]:
                    rec[2] = bl_i
                rec[3] = bc_i
        elif db == cur_day_b:
            if bl_i < sess_min_low:
                sess_min_low = bl_i
            if bh_i > sess_max_high:
                sess_max_high = bh_i

    sorted_days = [day_map[k] for k in sorted(day_map.keys())]
    n_d = len(sorted_days)
    pdh = sorted_days[-1][1] if n_d >= 1 else float(ctx["rh360"])
    pdl = sorted_days[-1][2] if n_d >= 1 else float(ctx["rl360"])
    w_slice = sorted_days[-min(7, n_d):] if n_d >= 1 else []
    pwh = max(x[1] for x in w_slice) if w_slice else pdh
    pwl = min(x[2] for x in w_slice) if w_slice else pdl

    default_datr = 45.0 if symbol == "XAUTUSD" else (1800.0 if symbol == "BTCUSD" else 95.0)
    if n_d >= 2:
        dc_list = [x[3] for x in sorted_days]
        d_ema10 = _ema_series(dc_list, 10)[-1]
        d_ema20 = _ema_series(dc_list, 20)[-1]
        d_trs = [sorted_days[0][1] - sorted_days[0][2]]
        for idx_d in range(1, n_d):
            hi_d, lo_d, pc_d = sorted_days[idx_d][1], sorted_days[idx_d][2], sorted_days[idx_d - 1][3]
            d_trs.append(max(hi_d - lo_d, abs(hi_d - pc_d), abs(lo_d - pc_d)))
        datr = sum(d_trs[-min(14, len(d_trs)):]) / min(14, len(d_trs))
        daily_trend_bull = (c > d_ema10) and (d_ema10 >= d_ema20)
        daily_trend_bear = (c < d_ema10) and (d_ema10 <= d_ema20)
    else:
        datr = default_datr
        daily_trend_bull = c > float(ctx["emad"])
        daily_trend_bear = c < float(ctx["emad"])
    datr = max(datr, 25.0 if symbol == "XAUTUSD" else (1200.0 if symbol == "BTCUSD" else 75.0))

    active_d_hammer_bull = False
    active_d_star_bear = False
    active_d_bull_low = 0.0
    active_d_bear_high = 0.0
    min_body_d = 0.50 if symbol == "XAUTUSD" else (25.0 if symbol == "BTCUSD" else 1.50)
    for idx_d in range(max(2, n_d - 3), n_d):
        do_i, dh_i, dl_i, dc_i = sorted_days[idx_d]
        do_p, _dh_p, _dl_p, dc_p = sorted_days[idx_d - 1]
        rng_d = max(dh_i - dl_i, 0.10)
        body_d = abs(dc_i - do_i)
        lw_d = min(do_i, dc_i) - dl_i
        uw_d = dh_i - max(do_i, dc_i)
        cpos_d = (dc_i - dl_i) / rng_d
        p5_lo = min(sorted_days[k][2] for k in range(max(0, idx_d - 5), idx_d))
        p5_hi = max(sorted_days[k][1] for k in range(max(0, idx_d - 5), idx_d))
        is_ham = (rng_d >= 0.45 * datr) and (lw_d / rng_d >= 0.42) and (lw_d >= 1.55 * max(body_d, min_body_d)) and (cpos_d >= 0.52) and (dl_i <= p5_lo + 0.35 * datr)
        is_beng = (dc_i > do_i) and (dc_p < do_p) and (dc_i >= do_p) and ((dc_i - do_i) >= 0.85 * (do_p - dc_p)) and ((dc_i - do_i) / rng_d >= 0.48)
        if (is_ham or is_beng) and not any(sorted_days[ck][2] <= dl_i for ck in range(idx_d + 1, n_d)):
            if sess_min_low > dl_i:
                active_d_hammer_bull = True
                active_d_bull_low = dl_i
        is_star = (rng_d >= 0.45 * datr) and (uw_d / rng_d >= 0.42) and (uw_d >= 1.55 * max(body_d, min_body_d)) and (cpos_d <= 0.48) and (dh_i >= p5_hi - 0.35 * datr)
        is_seng = (dc_i < do_i) and (dc_p > do_p) and (dc_i <= do_p) and ((do_i - dc_i) >= 0.85 * (dc_p - do_p)) and ((do_i - dc_i) / rng_d >= 0.48)
        if (is_star or is_seng) and not any(sorted_days[ck][1] >= dh_i for ck in range(idx_d + 1, n_d)):
            if sess_max_high < dh_i:
                active_d_star_bear = True
                active_d_bear_high = dh_i

    daily_bias = 1 if active_d_hammer_bull else (-1 if active_d_star_bear else 0)

    # Pool of causal HTF S/R levels (5-day H/L, confirmed daily pivots, weekly H/L, 4H/6H structural extremes)
    lvl_pool = [pdh, pdl, pwh, pwl, float(ctx["rh240"]), float(ctx["rl240"]), float(ctx["rh360"]), float(ctx["rl360"])]
    if n_d >= 5:
        lvl_pool.extend([max(x[1] for x in sorted_days[-5:]), min(x[2] for x in sorted_days[-5:])])
        for pidx in range(2, n_d - 2):
            if sorted_days[pidx][1] >= max(sorted_days[pidx - 1][1], sorted_days[pidx - 2][1], sorted_days[pidx + 1][1], sorted_days[pidx + 2][1]):
                lvl_pool.append(sorted_days[pidx][1])
            if sorted_days[pidx][2] <= min(sorted_days[pidx - 1][2], sorted_days[pidx - 2][2], sorted_days[pidx + 1][2], sorted_days[pidx + 2][2]):
                lvl_pool.append(sorted_days[pidx][2])
    lvl_pool = sorted({round(x, 2) for x in lvl_pool if x > 0})

    min_sr_gap = 4.50 if symbol == "XAUTUSD" else (240.0 if symbol == "BTCUSD" else 12.0)
    fallback_span = 110.0 if symbol == "XAUTUSD" else (4500.0 if symbol == "BTCUSD" else 180.0)
    res_above = [x for x in lvl_pool if x >= c + min_sr_gap]
    sup_below = [x for x in lvl_pool if x <= c - min_sr_gap]
    next_htf_res = min(res_above) if res_above else (c + fallback_span)
    next_htf_sup = max(sup_below) if sup_below else (c - fallback_span)

    sr_prox = max(4.5, min(12.0, 0.22 * datr)) if symbol == "XAUTUSD" else (0.22 * datr)
    near_htf_sup = any(abs(c - lv) <= sr_prox for lv in lvl_pool if lv <= c + 0.35 * sr_prox)
    near_htf_res = any(abs(lv - c) <= sr_prox for lv in lvl_pool if lv >= c - 0.35 * sr_prox)

    block_long_wall = blocked_by_round_wall(symbol, c, True)
    block_short_wall = blocked_by_round_wall(symbol, c, False)

    # 2. Causal Completed 30m Bars (exact :29 / :59 completion boundary)
    is_m30_close = mins in (29, 59)
    cur_30m_b = (ts_val // 1800) * 1800
    m30_map: Dict[int, List[float]] = {}
    for b in bars[-min(len(bars), 3600):]:
        bt = int(b.get("time", 0))
        b30_t = (bt // 1800) * 1800
        if b30_t < cur_30m_b or (is_m30_close and b30_t == cur_30m_b):
            bh_i, bl_i, bo_i, bc_i = float(b["high"]), float(b["low"]), float(b["open"]), float(b["close"])
            rec30 = m30_map.get(b30_t)
            if rec30 is None:
                m30_map[b30_t] = [bo_i, bh_i, bl_i, bc_i]
            else:
                if bh_i > rec30[1]:
                    rec30[1] = bh_i
                if bl_i < rec30[2]:
                    rec30[2] = bl_i
                rec30[3] = bc_i

    m30_list = [m30_map[k] for k in sorted(m30_map.keys())]
    sw3_l30_prev, sw3_h30_prev, atr30_cur = 0.0, 0.0, atr5 * 2.2
    if len(m30_list) >= 4:
        tr30_list = [m30_list[0][1] - m30_list[0][2]]
        for k_i in range(1, len(m30_list)):
            tr30_list.append(max(m30_list[k_i][1] - m30_list[k_i][2], abs(m30_list[k_i][1] - m30_list[k_i - 1][3]), abs(m30_list[k_i][2] - m30_list[k_i - 1][3])))
        atr30_cur = sum(tr30_list[-min(14, len(tr30_list)):]) / min(14, len(tr30_list))
        # Previous 3 completed 30m bars before current k30
        prev3 = m30_list[-4:-1]
        sw3_l30_prev = min(x[2] for x in prev3)
        sw3_h30_prev = max(x[1] for x in prev3)

    # 3. Exact 17:ATLAS 30m Base-Launch Engulfing Sniper (evaluated strictly at :29 / :59)
    atlas_30m_sig = None
    spec_cds = ctx.get("specialist_cd_until") or {}
    atlas_cd_ok = ts_val >= int(spec_cds.get("17:ATLAS|30m", 0))
    if is_m30_close and atlas_cd_ok and len(m30_list) >= 7 and not ctx["news_lock"]:
        sess_30m_ok = True
        if symbol == "XAUTUSD":
            ist_m = (hm_utc + 330) % 1440
            in_asia_5_10 = 300 <= ist_m <= 600
            in_lon_ny = 750 <= ist_m <= 1380
            if dow == 5 or (dow == 6 and hm_utc < 22 * 60 + 30) or (dow == 4 and hm_utc >= 19 * 60):
                sess_30m_ok = False
            elif (20 * 60 + 45) <= hm_utc <= (22 * 60 + 15) or float(ctx["spread"]) > 0.60 or not (in_asia_5_10 or in_lon_ny):
                sess_30m_ok = False
        if sess_30m_ok:
            bo, bh, bl, bc = m30_list[-1]
            po, ph, pl, pc = m30_list[-2]
            c30_arr = [x[3] for x in m30_list]
            e20_30 = _ema_series(c30_arr, 20)[-1]
            e50_30 = _ema_series(c30_arr, 50)[-1]
            box5_prev = m30_list[-6:-1]
            b5_h = max(x[1] for x in box5_prev)
            b5_l = min(x[2] for x in box5_prev)
            rng30 = max(bh - bl, 0.10 if symbol == "XAUTUSD" else 0.50)
            body30 = abs(bc - bo)
            prev_b30 = abs(pc - po)

            if symbol == "XAUTUSD":
                eff_a30 = max(atr30_cur, 0.22 * datr, 6.0)
                near_base = abs(bo - e20_30) <= 0.95 * eff_a30
                bull_eng = (
                    near_base and (bc > bo) and (bc > ph) and (body30 / rng30 >= 0.52)
                    and (0.35 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bh - bc) / rng30 <= 0.26) and (bc >= e20_30)
                    and (((pc <= po) and (bo <= pc + 0.20 * eff_a30) and (body30 >= 1.05 * max(prev_b30, 0.35))) or ((bc > b5_h) and ((b5_h - b5_l) <= 1.65 * eff_a30)))
                )
                bear_eng = (
                    near_base and (bc < bo) and (bc < pl) and (body30 / rng30 >= 0.52)
                    and (0.35 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bc - bl) / rng30 <= 0.26) and (bc <= e20_30)
                    and (((pc >= po) and (bo >= pc - 0.20 * eff_a30) and (body30 >= 1.05 * max(prev_b30, 0.35))) or ((bc < b5_l) and ((b5_h - b5_l) <= 1.65 * eff_a30)))
                )
                htf_l = active_d_hammer_bull or (near_htf_sup and (daily_trend_bull or e20_30 >= e50_30) and not active_d_star_bear) or (daily_trend_bull and e20_30 > e50_30 and c > float(ctx["ema200"]) and not active_d_star_bear)
                htf_s = active_d_star_bear or (near_htf_res and (daily_trend_bear or e20_30 <= e50_30) and not active_d_hammer_bull) or (daily_trend_bear and e20_30 < e50_30 and c < float(ctx["ema200"]) and not active_d_hammer_bull)
                flow_l = (float(ctx["l2_ratio"]) >= 1.01) and (ctx["d5"] > 0 or ctx["d15"] > 0) and (ctx["vz"] >= -0.05)
                flow_s = (float(ctx["l2_ratio"]) <= 0.99) and (ctx["d5"] < 0 or ctx["d15"] < 0) and (ctx["vz"] >= -0.05)
                if bull_eng and htf_l and flow_l:
                    sl_d = round_symbol_tick(symbol, max(4.50, min(20.00, (bc - min(bl, pl)) + 0.60)))
                    if (next_htf_res - bc) >= max(2.0 * sl_d, 14.0):
                        raw_tp = next_htf_res if next_htf_res >= (bc + 5.5 * sl_d) else (bc + 8.5 * sl_d)
                        atlas_30m_sig = {
                            "direction": "LONG", "sl_dist": sl_d, "tp_price": front_run_htf_target(symbol, raw_tp, "LONG"),
                            "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_ENGULF_HTF", "tf": "30m", "is_atlas": True,
                        }
                elif bear_eng and htf_s and flow_s:
                    sl_d = round_symbol_tick(symbol, max(4.50, min(20.00, (max(bh, ph) - bc) + 0.60)))
                    if (bc - next_htf_sup) >= max(2.0 * sl_d, 14.0):
                        raw_tp = next_htf_sup if next_htf_sup <= (bc - 5.5 * sl_d) else (bc - 8.5 * sl_d)
                        atlas_30m_sig = {
                            "direction": "SHORT", "sl_dist": sl_d, "tp_price": front_run_htf_target(symbol, raw_tp, "SHORT"),
                            "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_ENGULF_HTF", "tf": "30m", "is_atlas": True,
                        }
            else:
                eff_a30 = max(atr30_cur, 0.20 * datr)
                near_base = abs(bo - e20_30) <= 0.95 * eff_a30
                bull_eng = (
                    near_base and (bc > bo) and (bc > ph) and (body30 / rng30 >= 0.54)
                    and (0.40 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bh - bc) / rng30 <= 0.24) and (bc >= e20_30)
                    and (((pc <= po) and (bo <= pc + 0.20 * eff_a30) and (body30 >= 1.08 * max(prev_b30, 0.1))) or ((bc > b5_h) and ((b5_h - b5_l) <= 1.60 * eff_a30)))
                )
                bear_eng = (
                    near_base and (bc < bo) and (bc < pl) and (body30 / rng30 >= 0.54)
                    and (0.40 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bc - bl) / rng30 <= 0.24) and (bc <= e20_30)
                    and (((pc >= po) and (bo >= pc - 0.20 * eff_a30) and (body30 >= 1.08 * max(prev_b30, 0.1))) or ((bc < b5_l) and ((b5_h - b5_l) <= 1.60 * eff_a30)))
                )
                htf_l = active_d_hammer_bull or (near_htf_sup and (daily_trend_bull or e20_30 >= e50_30) and not active_d_star_bear)
                htf_s = active_d_star_bear or (near_htf_res and (daily_trend_bear or e20_30 <= e50_30) and not active_d_hammer_bull)
                flow_l = (float(ctx["l2_ratio"]) >= 1.03) and (ctx["d5"] > 0) and (ctx["d15"] > 0) and (ctx["vz"] >= 0.08)
                flow_s = (float(ctx["l2_ratio"]) <= 0.97) and (ctx["d5"] < 0) and (ctx["d15"] < 0) and (ctx["vz"] >= 0.08)
                sl_lo_b, sl_hi_b = (165.0, 950.0) if symbol == "BTCUSD" else (11.0, 42.0)
                if bull_eng and htf_l and flow_l:
                    sl_d = round_symbol_tick(symbol, max(sl_lo_b, min(sl_hi_b, (bc - min(bl, pl)) * 1.04)))
                    if (next_htf_res - bc) >= 2.2 * sl_d:
                        raw_tp = next_htf_res if next_htf_res >= (bc + 6.0 * sl_d) else (bc + 9.5 * sl_d)
                        atlas_30m_sig = {
                            "direction": "LONG", "sl_dist": sl_d, "tp_price": front_run_htf_target(symbol, raw_tp, "LONG"),
                            "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_ENGULF_HTF", "tf": "30m", "is_atlas": True,
                        }
                elif bear_eng and htf_s and flow_s:
                    sl_d = round_symbol_tick(symbol, max(sl_lo_b, min(sl_hi_b, (max(bh, ph) - bc) * 1.04)))
                    if (bc - next_htf_sup) >= 2.2 * sl_d:
                        raw_tp = next_htf_sup if next_htf_sup <= (bc - 6.0 * sl_d) else (bc - 9.5 * sl_d)
                        atlas_30m_sig = {
                            "direction": "SHORT", "sl_dist": sl_d, "tp_price": front_run_htf_target(symbol, raw_tp, "SHORT"),
                            "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_ENGULF_HTF", "tf": "30m", "is_atlas": True,
                        }

    # 4. Exact V1 5-Rule Consolidation Liquidity-Box Sniper (strictly 5m closes mins % 5 == 4 + 25m cooldown + >=3 distinct EQH/EQL)
    liq_sig = None
    if (mins % 5 == 4) and len(bars) >= 260 and not ctx["news_lock"] and (ts_val - m.last_liq_sig_ts) >= 1500:
        b5_slice = bars[-5:]
        o5 = float(b5_slice[0]["open"])
        h5 = max(float(x["high"]) for x in b5_slice)
        l5 = min(float(x["low"]) for x in b5_slice)
        body5 = max(abs(c - o5), 0.25 if symbol != "BTCUSD" else 5.0)
        lw5 = (min(o5, c) - l5) / body5
        uw5 = (h5 - max(o5, c)) / body5
        b_rec_5m = (c > o5 and (c - o5) >= 0.35 * max(h5 - l5, 0.2)) or (lw5 >= 1.25 and c >= o)
        s_rec_5m = (c < o5 and (o5 - c) >= 0.35 * max(h5 - l5, 0.2)) or (uw5 >= 1.25 and c <= o)

        liq_sess_ok = True
        if symbol == "XAUTUSD":
            in_ldn_ny_kz = (6 * 60 + 45) <= hm_utc <= (17 * 60 + 45)
            if dow == 5 or (dow == 6 and hm_utc < 22 * 60 + 15) or (dow == 4 and hm_utc >= 19 * 60 + 30):
                liq_sess_ok = False
            elif (20 * 60 + 45) <= hm_utc <= (22 * 60 + 15) or float(ctx["spread"]) > 0.50:
                liq_sess_ok = False
            elif (not in_ldn_ny_kz) and not (active_d_hammer_bull or active_d_star_bear):
                liq_sess_ok = False

        if liq_sess_ok:
            win_list = (90, 150) if symbol == "XAUTUSD" else (120, 240)
            for win_len in win_list:
                w_bars = bars[-(4 + win_len):-4]
                if len(w_bars) < win_len:
                    continue
                h_win = [float(x["high"]) for x in w_bars]
                l_win = [float(x["low"]) for x in w_bars]
                c_win = [float(x["close"]) for x in w_bars]
                box_hi, box_lo = max(h_win), min(l_win)
                box_w = box_hi - box_lo

                if symbol == "XAUTUSD":
                    if not (6.50 <= box_w <= min(18.50, 0.40 * datr)):
                        continue
                    in_core = sum(1 for cv in c_win if (box_lo + 0.08 * box_w) <= cv <= (box_hi - 0.08 * box_w)) / len(c_win)
                    if in_core < 0.68:
                        continue
                    tol = max(0.60, 0.12 * box_w)
                    if (l5 <= box_lo - 0.50) and (h5 <= box_hi - 0.40) and (box_lo + 0.30 <= c <= box_lo + 0.35 * box_w) and b_rec_5m and (c >= ctx["ema9"] - 0.30):
                        if _count_distinct_touches(h_win, box_hi, tol, True, 12) >= 3:
                            flow_ok = (ctx["l2_ratio"] >= 1.06) and (ctx["d5"] > 0) and (ctx["d15"] > 0 or ctx["b_abs"]) and (ctx["vz"] >= 0.10)
                            trend_ok = ((ctx["ema50"] > ctx["ema200"] and c >= ctx["ema50"] - 3.5) or active_d_hammer_bull or (near_htf_sup and owen_score >= 0.30)) and (not active_d_star_bear or (active_d_bear_high - c > 15.0))
                            if flow_ok and trend_ok and not block_long_wall:
                                buf_pts = max(0.80, min(1.75, 0.28 * atr5))
                                sl_d = round_symbol_tick(symbol, max(3.20, min(6.80, (c - l5) + buf_pts)))
                                liq_tgt = round_symbol_tick(symbol, box_hi + 0.35)
                                if (liq_tgt - c) >= max(2.40 * sl_d, 8.00):
                                    raw_tp = next_htf_res if next_htf_res >= (c + 4.8 * sl_d) else (c + 6.5 * sl_d)
                                    liq_sig = {
                                        "direction": "LONG", "sl_dist": sl_d, "exit_sd": round_symbol_tick(symbol, max(sl_d, sl_d / 0.85)),
                                        "tp_price": front_run_htf_target(symbol, raw_tp, "LONG"), "liq_target_px": liq_tgt,
                                        "box_mid_px": round(0.5 * (box_hi + box_lo), 2), "setup_agent": "5:LEO_x_7:NINA",
                                        "playbook": f"LIQ_BOX_SNIPER_{win_len}M", "tf": "5m", "is_liq_box": True,
                                    }
                                    break
                    if (h5 >= box_hi + 0.50) and (l5 >= box_lo + 0.40) and (box_hi - 0.35 * box_w <= c <= box_hi - 0.30) and s_rec_5m and (c <= ctx["ema9"] + 0.30):
                        if _count_distinct_touches(l_win, box_lo, tol, False, 12) >= 3:
                            flow_ok = (ctx["l2_ratio"] <= 0.94) and (ctx["d5"] < 0) and (ctx["d15"] < 0 or ctx["s_abs"]) and (ctx["vz"] >= 0.10)
                            trend_ok = ((ctx["ema50"] < ctx["ema200"] and c <= ctx["ema50"] + 3.5) or active_d_star_bear or (near_htf_res and owen_score <= -0.30)) and (not active_d_hammer_bull or (c - active_d_bull_low > 15.0))
                            if flow_ok and trend_ok and not block_short_wall:
                                buf_pts = max(0.80, min(1.75, 0.28 * atr5))
                                sl_d = round_symbol_tick(symbol, max(3.20, min(6.80, (h5 - c) + buf_pts)))
                                liq_tgt = round_symbol_tick(symbol, box_lo - 0.35)
                                if (c - liq_tgt) >= max(2.40 * sl_d, 8.00):
                                    raw_tp = next_htf_sup if next_htf_sup <= (c - 4.8 * sl_d) else (c - 6.5 * sl_d)
                                    liq_sig = {
                                        "direction": "SHORT", "sl_dist": sl_d, "exit_sd": round_symbol_tick(symbol, max(sl_d, sl_d / 0.85)),
                                        "tp_price": front_run_htf_target(symbol, raw_tp, "SHORT"), "liq_target_px": liq_tgt,
                                        "box_mid_px": round(0.5 * (box_hi + box_lo), 2), "setup_agent": "5:LEO_x_7:NINA",
                                        "playbook": f"LIQ_BOX_SNIPER_{win_len}M", "tf": "5m", "is_liq_box": True,
                                    }
                                    break
                elif symbol == "BTCUSD":
                    if not (420.0 <= box_w <= min(2000.0, 0.38 * datr)):
                        continue
                    in_core = sum(1 for cv in c_win if (box_lo + 0.08 * box_w) <= cv <= (box_hi - 0.08 * box_w)) / len(c_win)
                    if in_core < 0.68:
                        continue
                    tol = max(35.0, 0.12 * box_w)
                    if (l5 <= box_lo - 40.0) and (h5 <= box_hi - 35.0) and (box_lo + 20.0 <= c <= box_lo + 0.34 * box_w) and b_rec_5m and (c >= ctx["ema9"] - 25.0):
                        if _count_distinct_touches(h_win, box_hi, tol, True, 15) >= 3:
                            flow_ok = (ctx["l2_ratio"] >= 1.06) and (ctx["d5"] > 0) and (ctx["d15"] > 0) and (ctx["vz"] >= 0.15)
                            trend_ok = ((ctx["ema50"] > ctx["ema200"] and c >= ctx["ema200"] - 180.0) or active_d_hammer_bull) and (not active_d_star_bear)
                            if flow_ok and trend_ok and not block_long_wall:
                                sl_d = round_symbol_tick(symbol, max(175.0, min(480.0, (c - l5) + max(45.0, 0.28 * atr5))))
                                liq_tgt = round_symbol_tick(symbol, box_hi + 25.0)
                                if (liq_tgt - c) >= max(2.40 * sl_d, 550.0):
                                    raw_tp = next_htf_res if next_htf_res >= (c + 5.5 * sl_d) else (c + 8.5 * sl_d)
                                    liq_sig = {
                                        "direction": "LONG", "sl_dist": sl_d, "exit_sd": round_symbol_tick(symbol, max(sl_d, 380.0)),
                                        "tp_price": front_run_htf_target(symbol, raw_tp, "LONG"), "liq_target_px": liq_tgt,
                                        "box_mid_px": round(0.5 * (box_hi + box_lo), 2), "setup_agent": "5:LEO_x_7:NINA",
                                        "playbook": f"LIQ_BOX_SNIPER_{win_len}M", "tf": "5m", "is_liq_box": True,
                                    }
                                    break
                    if (h5 >= box_hi + 40.0) and (l5 >= box_lo + 35.0) and (box_hi - 0.34 * box_w <= c <= box_hi - 20.0) and s_rec_5m and (c <= ctx["ema9"] + 25.0):
                        if _count_distinct_touches(l_win, box_lo, tol, False, 15) >= 3:
                            flow_ok = (ctx["l2_ratio"] <= 0.94) and (ctx["d5"] < 0) and (ctx["d15"] < 0) and (ctx["vz"] >= 0.15)
                            trend_ok = ((ctx["ema50"] < ctx["ema200"] and c <= ctx["ema200"] + 180.0) or active_d_star_bear) and (not active_d_hammer_bull)
                            if flow_ok and trend_ok and not block_short_wall:
                                sl_d = round_symbol_tick(symbol, max(175.0, min(480.0, (h5 - c) + max(45.0, 0.28 * atr5))))
                                liq_tgt = round_symbol_tick(symbol, box_lo - 25.0)
                                if (c - liq_tgt) >= max(2.40 * sl_d, 550.0):
                                    raw_tp = next_htf_sup if next_htf_sup <= (c - 5.5 * sl_d) else (c - 8.5 * sl_d)
                                    liq_sig = {
                                        "direction": "SHORT", "sl_dist": sl_d, "exit_sd": round_symbol_tick(symbol, max(sl_d, 380.0)),
                                        "tp_price": front_run_htf_target(symbol, raw_tp, "SHORT"), "liq_target_px": liq_tgt,
                                        "box_mid_px": round(0.5 * (box_hi + box_lo), 2), "setup_agent": "5:LEO_x_7:NINA",
                                        "playbook": f"LIQ_BOX_SNIPER_{win_len}M", "tf": "5m", "is_liq_box": True,
                                    }
                                    break
                else:
                    if not (24.0 <= box_w <= min(115.0, 0.58 * datr)):
                        continue
                    in_core = sum(1 for cv in c_win if (box_lo + 0.08 * box_w) <= cv <= (box_hi - 0.08 * box_w)) / len(c_win)
                    if in_core < 0.68:
                        continue
                    tol = max(1.50, 0.12 * box_w)
                    if (l5 <= box_lo - 1.50) and (h5 <= box_hi - 1.20) and (box_lo + 0.80 <= c <= box_lo + 0.34 * box_w) and b_rec_5m and (c >= ctx["ema9"] - 1.0):
                        if _count_distinct_touches(h_win, box_hi, tol, True, 15) >= 3:
                            flow_ok = (ctx["l2_ratio"] >= 1.08) and (ctx["d5"] > 0) and (ctx["d15"] > 0) and (ctx["vz"] >= 0.20) and (owen_score >= 0.25)
                            trend_ok = ((ctx["ema50"] > ctx["ema200"] and c >= ctx["ema200"] - 8.0) or active_d_hammer_bull) and (not active_d_star_bear)
                            if flow_ok and trend_ok and not block_long_wall:
                                sl_d = round_symbol_tick(symbol, max(11.5, min(26.0, (c - l5) + max(1.80, 0.28 * atr5))))
                                liq_tgt = round_symbol_tick(symbol, box_hi + 1.00)
                                if (liq_tgt - c) >= max(2.40 * sl_d, 26.0):
                                    raw_tp = next_htf_res if next_htf_res >= (c + 5.5 * sl_d) else (c + 8.5 * sl_d)
                                    liq_sig = {
                                        "direction": "LONG", "sl_dist": sl_d, "exit_sd": sl_d,
                                        "tp_price": front_run_htf_target(symbol, raw_tp, "LONG"), "liq_target_px": liq_tgt,
                                        "box_mid_px": round(0.5 * (box_hi + box_lo), 2), "setup_agent": "5:LEO_x_7:NINA",
                                        "playbook": f"LIQ_BOX_SNIPER_{win_len}M", "tf": "5m", "is_liq_box": True,
                                    }
                                    break
                    if (h5 >= box_hi + 1.50) and (l5 >= box_lo + 1.20) and (box_hi - 0.34 * box_w <= c <= box_hi - 0.80) and s_rec_5m and (c <= ctx["ema9"] + 1.0):
                        if _count_distinct_touches(l_win, box_lo, tol, False, 15) >= 3:
                            flow_ok = (ctx["l2_ratio"] <= 0.92) and (ctx["d5"] < 0) and (ctx["d15"] < 0) and (ctx["vz"] >= 0.20) and (owen_score <= -0.25)
                            trend_ok = ((ctx["ema50"] < ctx["ema200"] and c <= ctx["ema200"] + 8.0) or active_d_star_bear) and (not active_d_hammer_bull)
                            if flow_ok and trend_ok and not block_short_wall:
                                sl_d = round_symbol_tick(symbol, max(11.5, min(26.0, (h5 - c) + max(1.80, 0.28 * atr5))))
                                liq_tgt = round_symbol_tick(symbol, box_lo - 1.00)
                                if (c - liq_tgt) >= max(2.40 * sl_d, 26.0):
                                    raw_tp = next_htf_sup if next_htf_sup <= (c - 5.5 * sl_d) else (c - 8.5 * sl_d)
                                    liq_sig = {
                                        "direction": "SHORT", "sl_dist": sl_d, "exit_sd": sl_d,
                                        "tp_price": front_run_htf_target(symbol, raw_tp, "SHORT"), "liq_target_px": liq_tgt,
                                        "box_mid_px": round(0.5 * (box_hi + box_lo), 2), "setup_agent": "5:LEO_x_7:NINA",
                                        "playbook": f"LIQ_BOX_SNIPER_{win_len}M", "tf": "5m", "is_liq_box": True,
                                    }
                                    break
            if liq_sig is not None:
                m.last_liq_sig_ts = ts_val

    # 5. Live 5-Vote Bear/Bull Reversal Counters & Flow Flags for V1 P3 Exit Engine
    b_mss_v = bool(ctx["b_mss"]) if symbol == "XAUTUSD" else bool(ctx["b_mss_5b"])
    s_mss_v = bool(ctx["s_mss"]) if symbol == "XAUTUSD" else bool(ctx["s_mss_5b"])
    vz_v = float(ctx["vz"]) if symbol == "XAUTUSD" else float(ctx["vol_z_30"])
    bear_votes = (
        int(c < o and (ctx["uw"] >= 1.15 or ctx["bear_disp"]))
        + int(ctx["d5"] < 0 and ctx["d15"] < 0)
        + int(ctx["l2_ratio"] <= 0.88)
        + int(s_mss_v and c < ctx["ema15"])
        + int(vz_v >= 1.15 and c < o)
    )
    bull_votes = (
        int(c > o and (ctx["lw"] >= 1.15 or ctx["bull_disp"]))
        + int(ctx["d5"] > 0 and ctx["d15"] > 0)
        + int(ctx["l2_ratio"] >= 1.12)
        + int(b_mss_v and c > ctx["ema15"])
        + int(vz_v >= 1.15 and c > o)
    )
    bull_flow_ok = (int(c >= ctx["ema15"]) + int(ctx["d15"] >= 0) + int(ctx["l2_ratio"] >= 0.99)) >= 2
    bear_flow_ok = (int(c <= ctx["ema15"]) + int(ctx["d15"] <= 0) + int(ctx["l2_ratio"] <= 1.01)) >= 2
    sw60_bars = bars[-min(len(bars), 60):]
    sw60_l = min(float(x["low"]) for x in sw60_bars) if sw60_bars else l
    sw60_h = max(float(x["high"]) for x in sw60_bars) if sw60_bars else h

    return {
        "pdh": pdh, "pdl": pdl, "pwh": pwh, "pwl": pwl,
        "datr": datr,
        "daily_bias": daily_bias,
        "active_d_hammer_bull": active_d_hammer_bull,
        "active_d_star_bear": active_d_star_bear,
        "active_d_bull_low": active_d_bull_low,
        "active_d_bear_high": active_d_bear_high,
        "next_htf_res": next_htf_res,
        "next_htf_sup": next_htf_sup,
        "near_htf_sup": near_htf_sup,
        "near_htf_res": near_htf_res,
        "block_long_wall": block_long_wall,
        "block_short_wall": block_short_wall,
        "is_m30_close": is_m30_close,
        "atr30": atr30_cur,
        "sw3_l30_prev": sw3_l30_prev,
        "sw3_h30_prev": sw3_h30_prev,
        "bear_votes": bear_votes,
        "bull_votes": bull_votes,
        "bull_flow_ok": bull_flow_ok,
        "bear_flow_ok": bear_flow_ok,
        "sw60_l": sw60_l,
        "sw60_h": sw60_h,
        "liq_sig": liq_sig,
        "atlas_30m_sig": atlas_30m_sig,
    }


def enrich_desk_liq_magnet(symbol: str, sig: Dict[str, Any], ctx: Dict[str, Any], datr: float):
    """Exact V1 P3 Consolidation-Box Liquidity Magnet Enrichment onto Desk Sweep Setups."""
    bars = list(HUB.markets[symbol].bars_1m)
    if len(bars) < 255:
        return
    ag_pb = f"{sig.get('setup_agent', '')} {sig.get('playbook', '')}"
    epx = float(ctx["c"])
    sld = float(sig["sl_dist"])
    is_l = sig["direction"] == "LONG"

    if symbol == "XAUTUSD":
        if any(tok in ag_pb for tok in ("JUDAS", "NINA", "2H_SWEEP")):
            bh_120, bl_120 = float(ctx["rh120"]), float(ctx["rl120"])
            bw_120 = bh_120 - bl_120
            if 6.0 <= bw_120 <= 20.0:
                if is_l and (epx <= bl_120 + 0.35 * bw_120) and ((bh_120 - epx) >= 2.2 * sld):
                    sig["liq_target_px"] = round_symbol_tick(symbol, bh_120 + 0.30)
                    sig["box_mid_px"] = round(0.5 * (bh_120 + bl_120), 2)
                elif (not is_l) and (epx >= bh_120 - 0.35 * bw_120) and ((epx - bl_120) >= 2.2 * sld):
                    sig["liq_target_px"] = round_symbol_tick(symbol, bl_120 - 0.30)
                    sig["box_mid_px"] = round(0.5 * (bh_120 + bl_120), 2)
    elif symbol == "BTCUSD":
        if any(tok in ag_pb for tok in ("JUDAS", "TRAP", "NINA", "SAM", "MAYA")):
            for w_len, bh_v, bl_v in ((120, float(ctx["rh120"]), float(ctx["rl120"])), (240, float(ctx["rh240"]), float(ctx["rl240"]))):
                bw = bh_v - bl_v
                if 380.0 <= bw <= min(2100.0, 0.38 * datr):
                    tol_b = max(35.0, 0.13 * bw)
                    w_slice = bars[-(1 + w_len):-1]
                    if is_l and (epx <= bl_v + 0.34 * bw) and ((bh_v - epx) >= 2.20 * sld):
                        if _count_distinct_touches([float(x["high"]) for x in w_slice], bh_v, tol_b, True, 12) >= 2:
                            sig["liq_target_px"] = round_symbol_tick(symbol, bh_v + 20.0)
                            sig["box_mid_px"] = round(0.5 * (bh_v + bl_v), 2)
                            break
                    elif (not is_l) and (epx >= bh_v - 0.34 * bw) and ((epx - bl_v) >= 2.20 * sld):
                        if _count_distinct_touches([float(x["low"]) for x in w_slice], bl_v, tol_b, False, 12) >= 2:
                            sig["liq_target_px"] = round_symbol_tick(symbol, bl_v - 20.0)
                            sig["box_mid_px"] = round(0.5 * (bh_v + bl_v), 2)
                            break
    else:
        if any(tok in ag_pb for tok in ("LEO", "NINA", "SAM", "MAYA", "TRAP", "SWEEP", "ABSORPTION", "CVD")):
            for w_len, bh_v, bl_v in ((120, float(ctx["rh120"]), float(ctx["rl120"])), (240, float(ctx["rh240"]), float(ctx["rl240"]))):
                bw = bh_v - bl_v
                if 24.0 <= bw <= min(115.0, 0.58 * datr):
                    tol_b = max(1.50, 0.13 * bw)
                    w_slice = bars[-(1 + w_len):-1]
                    if is_l and (epx <= bl_v + 0.34 * bw) and ((bh_v - epx) >= 1.85 * sld):
                        if _count_distinct_touches([float(x["high"]) for x in w_slice], bh_v, tol_b, True, 12) >= 2:
                            sig["liq_target_px"] = round_symbol_tick(symbol, bh_v + 0.80)
                            sig["box_mid_px"] = round(0.5 * (bh_v + bl_v), 2)
                            break
                    elif (not is_l) and (epx >= bh_v - 0.34 * bw) and ((epx - bl_v) >= 1.85 * sld):
                        if _count_distinct_touches([float(x["low"]) for x in w_slice], bl_v, tol_b, False, 12) >= 2:
                            sig["liq_target_px"] = round_symbol_tick(symbol, bl_v - 0.80)
                            sig["box_mid_px"] = round(0.5 * (bh_v + bl_v), 2)
                            break


# ==============================================================================
# MULTI-BROKER ACCOUNT CLIENT (DELTA, PICKMYTRADE, WEBHOOK, MT5_API, TRADOVATE)
# ==============================================================================
class MultiBrokerAccountClient:
    def __init__(self, acct_dict: Dict[str, Any], base_url: str = "https://api.india.delta.exchange"):
        self.id = str(acct_dict.get("id", f"acct_{int(time.time()*1000)}"))
        self.label = str(acct_dict.get("label", "Primary Account"))
        btype = str(acct_dict.get("broker_type", "DELTA")).upper()
        self.broker_type = btype if btype in BROKER_TYPES else "DELTA"
        self.mode = str(acct_dict.get("mode", "PAPER")).upper()
        smode = str(acct_dict.get("sizing_mode") or ("RISK_USD" if self.broker_type == "DELTA" else "FIXED_LOT")).upper()
        self.sizing_mode = smode if smode in SIZING_MODES else "FIXED_LOT"

        self.leverage = max(1, min(200, int(acct_dict.get("leverage", 50) or 50)))
        self.applied_pair_leverage: Dict[str, int] = {}
        self.risk_usd = float(acct_dict.get("risk_usd", 5.0))
        self.liq_guard = bool(acct_dict.get("liq_guard", True))
        # Strict privacy guarantee: ONLY a DELTA account can ever be the public default account
        self.is_default = bool(acct_dict.get("is_default", False)) if self.broker_type == "DELTA" else False
        # All DELTA accounts enforce instant MARKET execution so zero Maker-Chaser delay shifts fills/SL across accounts
        if self.broker_type == "DELTA":
            self.entry_order_mode = "MARKET"
        else:
            emode = str(acct_dict.get("entry_order_mode", "MARKET")).upper()
            self.entry_order_mode = emode if emode in DELTA_ENTRY_MODES else "MARKET"

        # Per-pair symbol, fixed lots, $/point, tick size
        raw_enabled = acct_dict.get("enabled_pairs") if isinstance(acct_dict.get("enabled_pairs"), list) else None
        self.pair_configs: Dict[str, Dict[str, Any]] = normalize_pair_configs(
            acct_dict.get("pair_configs"), self.broker_type, enabled_pairs_fallback=raw_enabled
        )
        self.enabled_pairs: List[str] = [s for s in PAIRS if self.pair_configs[s]["enabled"]]

        # Delta Exchange credentials
        self.delta_account_id = str(acct_dict.get("delta_account_id", ""))
        self.api_key = str(acct_dict.get("api_key", ""))
        self.api_secret = str(acct_dict.get("api_secret", ""))
        self.base_url = base_url
        self.time_offset = 0

        # PickMyTrade & Generic Webhook credentials
        self.webhook_url = str(acct_dict.get("webhook_url", "")).strip()
        self.webhook_token = str(acct_dict.get("webhook_token", "")).strip()
        self.webhook_secret = str(acct_dict.get("webhook_secret", "")).strip()
        self.webhook_preset = str(acct_dict.get("webhook_preset", "STANDARD_JSON")).upper()
        self.custom_template = str(acct_dict.get("custom_template", "")).strip()
        self.broker_account_id = str(acct_dict.get("broker_account_id", "")).strip()
        self.strategy_name = str(acct_dict.get("strategy_name", "SyndicateGold")).strip() or "SyndicateGold"
        self.pickmytrade_template_json = str(acct_dict.get("pickmytrade_template_json", "")).strip()
        try:
            self.sl_buffer_pts = max(0.0, float(acct_dict.get("sl_buffer_pts", 3.0)))
        except Exception:
            self.sl_buffer_pts = 3.0
        try:
            self.fixed_sl_pts = max(0.0, float(acct_dict.get("fixed_sl_pts", 20.0)))
        except Exception:
            self.fixed_sl_pts = 20.0
        try:
            self.fixed_tp_pts = max(0.0, float(acct_dict.get("fixed_tp_pts", 35.0)))
        except Exception:
            self.fixed_tp_pts = 35.0

        raw_sl_mode = str(acct_dict.get("sl_mode") or "").upper()
        if raw_sl_mode in ("DOLLAR", "POINTS"):
            raw_sl_mode = "POINTS_BUFFER"
        if raw_sl_mode not in ("TEMPLATE_RAW", "FIXED_POINTS", "POINTS_BUFFER", "PERCENTAGE"):
            raw_sl_mode = "TEMPLATE_RAW" if self.pickmytrade_template_json else "FIXED_POINTS"
        self.sl_mode = raw_sl_mode
        self.send_tp = bool(acct_dict.get("send_tp", True))
        self.reverse_order_close = bool(acct_dict.get("reverse_order_close", True))
        self.multiple_accounts_json = str(acct_dict.get("multiple_accounts_json", "")).strip()

        # MT5 API / Bridge credentials
        self.mt5_login = str(acct_dict.get("mt5_login", "")).strip()
        self.mt5_server = str(acct_dict.get("mt5_server", "")).strip()
        self.mt5_api_url = str(acct_dict.get("mt5_api_url", "")).strip()
        self.bridge_token = str(acct_dict.get("bridge_token", "")).strip()
        if self.broker_type == "MT5_API" and not self.bridge_token:
            self.bridge_token = secrets.token_urlsafe(18)
        try:
            self.max_spread_pts = float(acct_dict.get("max_spread_pts", 1.5))
        except Exception:
            self.max_spread_pts = 1.5
        try:
            self.magic_number = int(acct_dict.get("magic_number", 506101))
        except Exception:
            self.magic_number = 506101
        self.last_bridge_heartbeat_ts = float(acct_dict.get("last_bridge_heartbeat_ts", 0.0))

        # Direct Tradovate REST API credentials
        self.tradovate_env = str(acct_dict.get("tradovate_env", "demo")).lower()
        if self.tradovate_env not in ("live", "demo"):
            self.tradovate_env = "demo"
        self.tradovate_user = str(acct_dict.get("tradovate_user", "")).strip()
        self.tradovate_pass = str(acct_dict.get("tradovate_pass", ""))
        self.tradovate_cid = str(acct_dict.get("tradovate_cid", "0")).strip()
        self.tradovate_sec = str(acct_dict.get("tradovate_sec", "")).strip()
        self.tradovate_access_token = ""
        self.tradovate_token_expiry = 0.0
        self.tradovate_resolved_acct_id: Optional[int] = None

        default_bal = 50000.0 if self.broker_type in ("PICKMYTRADE", "TRADOVATE_API") else 100.0
        raw_bal = acct_dict.get("wallet_balance_usd")
        raw_free = acct_dict.get("free_margin_usd")
        self.wallet_balance_usd = float(raw_bal) if raw_bal is not None else default_bal
        self.free_margin_usd = float(raw_free) if raw_free is not None else self.wallet_balance_usd
        self.last_balance_ts = 0.0

    def get_effective_sl_pts(self, canonical_sym: str, sl_dist: float, ref_px: float = 0.0) -> float:
        """Returns the actual SL distance (in raw price points) placed on the target broker."""
        base_sl = max(float(sl_dist or 0.0), 1e-6)
        if self.broker_type == "PICKMYTRADE":
            if self.sl_mode == "POINTS_BUFFER":
                return max(base_sl + float(self.sl_buffer_pts), 1e-6)
            if self.sl_mode == "FIXED_POINTS":
                return max(float(self.fixed_sl_pts) if self.fixed_sl_pts > 0 else base_sl, 1e-6)
            if self.sl_mode == "TEMPLATE_RAW":
                if self.pickmytrade_template_json:
                    try:
                        tpl = json.loads(self.pickmytrade_template_json)
                        if isinstance(tpl, dict) and float(tpl.get("dollar_sl") or 0.0) > 0:
                            return float(tpl["dollar_sl"])
                    except Exception:
                        pass
                return max(float(self.fixed_sl_pts) if self.fixed_sl_pts > 0 else base_sl, 1e-6)
        return base_sl

    @property
    def is_live_authenticated(self) -> bool:
        if self.mode != "LIVE":
            return False
        if self.broker_type == "DELTA":
            return bool(self.api_key and self.api_secret)
        if self.broker_type in ("PICKMYTRADE", "WEBHOOK"):
            return bool(self.webhook_url)
        if self.broker_type == "MT5_API":
            return bool(self.bridge_token or self.mt5_api_url)
        if self.broker_type == "TRADOVATE_API":
            return bool(self.tradovate_user and self.tradovate_pass and self.tradovate_sec)
        return False

    def get_pair_cfg(self, canonical_sym: str) -> Dict[str, Any]:
        return self.pair_configs.get(canonical_sym) or normalize_pair_configs({}, self.broker_type)[canonical_sym]

    def _masked_identifier(self) -> str:
        if self.broker_type == "DELTA":
            return mask_secret(self.api_key, "dk_")
        if self.broker_type == "PICKMYTRADE":
            return mask_secret(self.webhook_token or self.webhook_url, "pmt_")
        if self.broker_type == "WEBHOOK":
            return mask_secret(self.webhook_secret or self.webhook_url, "wh_")
        if self.broker_type == "MT5_API":
            return f"MT5:{self.mt5_login or 'bridge'}"
        if self.broker_type == "TRADOVATE_API":
            return f"TV:{self.tradovate_user or 'api'}"
        return "configured"

    def to_public_dict(self) -> Dict[str, Any]:
        self.enabled_pairs = [s for s in PAIRS if self.pair_configs[s]["enabled"]]
        return {
            "id": self.id,
            "label": self.label,
            "broker_type": self.broker_type,
            "sizing_mode": self.sizing_mode,
            "delta_account_id": self.delta_account_id or "—",
            "masked_key": self._masked_identifier(),
            "is_default": self.is_default if self.broker_type == "DELTA" else False,
            "mode": self.mode,
            "entry_order_mode": self.entry_order_mode,
            "risk_usd": round(self.risk_usd, 2),
            "leverage": self.leverage,
            "liq_guard": self.liq_guard,
            "enabled_pairs": list(self.enabled_pairs),
            "pair_configs": self.pair_configs,
            "webhook_url": self.webhook_url,
            "webhook_token_masked": mask_secret(self.webhook_token, "tok_") if self.webhook_token else "",
            "webhook_secret_masked": mask_secret(self.webhook_secret, "sec_") if self.webhook_secret else "",
            "webhook_preset": self.webhook_preset,
            "custom_template": self.custom_template,
            "broker_account_id": self.broker_account_id,
            "strategy_name": self.strategy_name,
            "pickmytrade_template_json": self.pickmytrade_template_json,
            "sl_buffer_pts": self.sl_buffer_pts,
            "fixed_sl_pts": self.fixed_sl_pts,
            "fixed_tp_pts": self.fixed_tp_pts,
            "sl_mode": self.sl_mode,
            "send_tp": self.send_tp,
            "reverse_order_close": self.reverse_order_close,
            "multiple_accounts_json": self.multiple_accounts_json,
            "mt5_login": self.mt5_login,
            "mt5_server": self.mt5_server,
            "mt5_api_url": self.mt5_api_url,
            "bridge_token": self.bridge_token,
            "bridge_online": (time.time() - self.last_bridge_heartbeat_ts) < 30.0 if self.last_bridge_heartbeat_ts > 0 else False,
            "max_spread_pts": self.max_spread_pts,
            "magic_number": self.magic_number,
            "tradovate_env": self.tradovate_env,
            "tradovate_user": self.tradovate_user,
            "tradovate_cid": self.tradovate_cid,
            "wallet_balance_usd": round(self.wallet_balance_usd, 2),
            "free_margin_usd": round(self.free_margin_usd, 2),
        }

    def to_storage_dict(self) -> Dict[str, Any]:
        d = self.to_public_dict()
        d["api_key"] = self.api_key
        d["api_secret"] = self.api_secret
        d["webhook_token"] = self.webhook_token
        d["webhook_secret"] = self.webhook_secret
        d["tradovate_pass"] = self.tradovate_pass
        d["tradovate_sec"] = self.tradovate_sec
        return d

    # --------------------------------------------------------------------------
    # DELTA EXCHANGE INDIA REST METHODS
    # --------------------------------------------------------------------------
    def _sign(self, method: str, path: str, body: str, ts: str) -> str:
        msg = method + ts + path + body
        return hmac.new(self.api_secret.encode("utf-8"), msg.encode("utf-8"), hashlib.sha256).hexdigest()

    def _headers(self, method: str, path: str, body: str = "") -> Dict[str, str]:
        ts = str(int(time.time() + self.time_offset))
        sig = self._sign(method, path, body, ts) if self.api_secret else ""
        return {
            "api-key": self.api_key,
            "timestamp": ts,
            "signature": sig,
            "Content-Type": "application/json",
            "User-Agent": "SyndicateMultiBroker/4.0",
        }

    def request(self, method: str, path: str, payload_dict: Optional[Dict[str, Any]] = None, tag: str = "DELTA") -> Dict[str, Any]:
        url = self.base_url + path
        payload = json.dumps(payload_dict) if payload_dict is not None else ""
        data = payload.encode("utf-8") if payload else None
        req = urllib.request.Request(url, data=data, headers=self._headers(method, path, payload), method=method)
        try:
            with urllib.request.urlopen(req, timeout=8) as r:
                date_hdr = r.headers.get("Date")
                if date_hdr:
                    try:
                        from email.utils import parsedate_to_datetime
                        srv_ts = int(parsedate_to_datetime(date_hdr).timestamp())
                        self.time_offset = srv_ts - int(time.time())
                    except Exception:
                        pass
                res = json.loads(r.read().decode("utf-8"))
                if res.get("success"):
                    return res
                return {"success": False, "error": str(res.get("error", res))}
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            return {"success": False, "error": f"HTTP {e.code}: {err_body}"}
        except Exception as e:
            return {"success": False, "error": str(e)}

    def fetch_balance(self, force: bool = False) -> Tuple[float, float]:
        if self.broker_type != "DELTA" or not self.api_key or not self.api_secret:
            return self.wallet_balance_usd, self.free_margin_usd
        if not force and (time.time() - self.last_balance_ts) < 12.0:
            return self.wallet_balance_usd, self.free_margin_usd
        res = self.request("GET", "/v2/wallet/balances", tag="BALANCE")
        if res.get("success"):
            for b in res.get("result", []):
                if b.get("asset_symbol") in ("USD", "USDT"):
                    avail = float(b.get("available_balance", 0.0))
                    bal = float(b.get("balance", avail))
                    self.free_margin_usd = round(avail, 2)
                    self.wallet_balance_usd = round(bal, 2)
                    self.last_balance_ts = time.time()
                    break
        return self.wallet_balance_usd, self.free_margin_usd

    def get_effective_leverage(self, symbol: str) -> int:
        pcfg = self.get_pair_cfg(symbol)
        plev = int(pcfg.get("leverage", 0) or 0)
        base = plev if plev > 0 else int(self.leverage or 50)
        return max(1, min(200, base))

    def ensure_leverage(self, symbol: str, force: bool = False) -> int:
        target_lev = self.get_effective_leverage(symbol)
        if self.broker_type != "DELTA" or not self.is_live_authenticated:
            self.applied_pair_leverage[symbol] = target_lev
            return target_lev
        if not force and self.applied_pair_leverage.get(symbol) == target_lev:
            return target_lev
        pid = PAIR_SPECS[symbol]["product_id"]
        for cand_lev in ([target_lev] + [fb for fb in (100, 50, 25, 20) if fb < target_lev]):
            res = self.request("POST", f"/v2/products/{pid}/orders/leverage", {"leverage": str(cand_lev)}, tag=f"LEV_{symbol}")
            if res.get("success"):
                self.applied_pair_leverage[symbol] = cand_lev
                return cand_lev
        return self.applied_pair_leverage.get(symbol, target_lev)

    def fetch_open_positions_map(self) -> Optional[Dict[str, Dict[str, Any]]]:
        if self.broker_type != "DELTA" or not self.is_live_authenticated:
            return None
        res = self.request("GET", "/v2/positions/margined", tag="POS_SYNC")
        if not res.get("success"):
            return None
        out: Dict[str, Dict[str, Any]] = {s: {"size": 0} for s in PAIRS}
        for pos in res.get("result", []):
            sym = str(pos.get("product_symbol", ""))
            pid = int(pos.get("product_id", 0) or 0)
            matched_sym = None
            for s, spec in PAIR_SPECS.items():
                if sym == s or (pid and pid == spec["product_id"]):
                    matched_sym = s
                    break
            if matched_sym:
                sz = int(float(pos.get("size", 0)))
                if sz != 0:
                    out[matched_sym] = {
                        "size": sz,
                        "direction": "LONG" if sz > 0 else "SHORT",
                        "entry_price": float(pos.get("entry_price", 0)),
                        "margin": float(pos.get("margin", 0)),
                        "unrealized_pnl": float(pos.get("unrealized_pnl", 0)),
                    }
        return out

    def _delta_cid(self, symbol: str, kind: str) -> str:
        short = PAIR_SPECS.get(symbol, {}).get("short", symbol[:4])
        return f"p61_{kind}_{short}_{secrets.token_hex(5)}"[:32]

    def _audit_delta_log(self, action: str, symbol: str, qty: float, ok: bool, code: int, msg: str):
        hub = globals().get("HUB")
        if hub is not None:
            hub.record_dispatch_log(self, action, symbol, qty, ok, code, msg)

    def place_market_order(self, symbol: str, direction: str, lots: Any, ref_price: float, reduce_only: bool = False) -> Dict[str, Any]:
        side = "buy" if direction == "LONG" else "sell"
        if reduce_only:
            side = "sell" if direction == "LONG" else "buy"
        if self.broker_type == "DELTA" and self.is_live_authenticated:
            payload: Dict[str, Any] = {
                "product_id": PAIR_SPECS[symbol]["product_id"],
                "product_symbol": symbol,
                "size": int(round(float(lots))),
                "side": side,
                "order_type": "market_order",
                "client_order_id": self._delta_cid(symbol, "cls" if reduce_only else "ent"),
            }
            if reduce_only:
                payload["reduce_only"] = True
            return self.request("POST", "/v2/orders", payload, tag=f"MKT_{symbol}")
        return {
            "success": True,
            "result": {"id": f"PAPER_{int(time.time()*1000)}", "average_fill_price": str(ref_price)},
        }

    def place_entry_order(self, symbol: str, direction: str, lots: Any, ref_price: float) -> Dict[str, Any]:
        """
        Delta Instant Market Entry:
        - Fires an immediate Market Order (0.0s delay) across all DELTA accounts (Paper & Live)
          so every Delta account enters simultaneously on the exact same signal tick.
        """
        int_lots = max(1, int(round(float(lots))))
        res = self.place_market_order(symbol, direction, int_lots, ref_price, reduce_only=False)
        res["entry_is_maker"] = False
        res["maker_frac"] = 0.0
        res["maker_lots"] = 0
        res["taker_lots"] = int_lots
        if self.broker_type == "DELTA" and self.is_live_authenticated and res.get("success"):
            ord_res = res.get("result") if isinstance(res.get("result"), dict) else {}
            avg_raw = ord_res.get("average_fill_price") if ord_res else None
            try:
                avg_val = float(avg_raw) if avg_raw is not None else 0.0
            except Exception:
                avg_val = 0.0
            if avg_val <= 0:
                latest_f = self.fetch_latest_fill(symbol, since_ts=int(time.time()) - 5)
                if latest_f and float(latest_f.get("price") or 0.0) > 0 and isinstance(res.get("result"), dict):
                    res["result"]["average_fill_price"] = str(round(float(latest_f["price"]), 2))
        return res

    def place_maker_tp_order(self, symbol: str, direction: str, lots: Any, tp_price: float) -> Optional[Any]:
        """Places a resting exchange-side reduce-only Maker Limit TP order on Delta Exchange (with post-only crossing fallback)."""
        if self.broker_type != "DELTA" or float(lots) <= 0 or not self.is_live_authenticated:
            return None
        side = "sell" if direction == "LONG" else "buy"
        px_str = f"{round_symbol_tick(symbol, float(tp_price)):.2f}"
        int_lots = max(1, int(round(float(lots))))
        cid = self._delta_cid(symbol, "tp")
        res = self.request("POST", "/v2/orders", {
            "product_id": PAIR_SPECS[symbol]["product_id"],
            "product_symbol": symbol,
            "size": int_lots,
            "side": side,
            "order_type": "limit_order",
            "limit_price": px_str,
            "post_only": True,
            "reduce_only": True,
            "client_order_id": cid,
        }, tag=f"MAKER_TP_{symbol}")
        if res.get("success") and isinstance(res.get("result"), dict):
            oid = res["result"].get("id")
            self._audit_delta_log("MAKER_TP", symbol, float(int_lots), True, 200, f"Placed TP @ ${px_str} (id={oid}, cid={cid})")
            return oid
        # Fallback if post_only crossed spread: place standard reduce-only limit at the exact same shared TP price
        cid2 = self._delta_cid(symbol, "tpl")
        res2 = self.request("POST", "/v2/orders", {
            "product_id": PAIR_SPECS[symbol]["product_id"],
            "product_symbol": symbol,
            "size": int_lots,
            "side": side,
            "order_type": "limit_order",
            "limit_price": px_str,
            "reduce_only": True,
            "client_order_id": cid2,
        }, tag=f"LIMIT_TP_{symbol}")
        if res2.get("success") and isinstance(res2.get("result"), dict):
            oid2 = res2["result"].get("id")
            self._audit_delta_log("LIMIT_TP", symbol, float(int_lots), True, 200, f"Placed Reduce-Only TP @ ${px_str} (id={oid2}, cid={cid2})")
            return oid2
        self._audit_delta_log("MAKER_TP", symbol, float(int_lots), False, 0, f"TP failed @ ${px_str}: {res2.get('error') or res.get('error', 'Unknown')}")
        return None

    def sync_exchange_sl(self, symbol: str, direction: str, lots: Any, sl_price: float, pos_state: Dict[str, Any]):
        """Places or updates a resting exchange-side reduce-only Stop-Loss order on Delta Exchange."""
        if self.broker_type != "DELTA":
            pos_state["exchange_sl_price"] = round(float(sl_price), 2)
            return
        target_sl = round_symbol_tick(symbol, float(sl_price))
        sl_str = f"{target_sl:.2f}"
        side = "sell" if direction == "LONG" else "buy"
        pid = PAIR_SPECS[symbol]["product_id"]
        int_lots = int(round(float(lots)))

        if not self.is_live_authenticated:
            pos_state["exchange_sl_price"] = target_sl
            return

        if pos_state.get("sl_order_id") and pos_state.get("exchange_sl_price") == target_sl and pos_state.get("sl_order_lots") == int_lots:
            return

        if pos_state.get("sl_order_id") is not None:
            upd = self.request("PUT", "/v2/orders", {
                "id": pos_state["sl_order_id"],
                "product_id": pid,
                "product_symbol": symbol,
                "size": int_lots,
                "stop_price": sl_str,
            }, tag=f"SL_UPD_{symbol}")
            if upd.get("success"):
                pos_state["exchange_sl_price"] = target_sl
                pos_state["sl_order_lots"] = int_lots
                self._audit_delta_log("SL_UPD", symbol, float(int_lots), True, 200, f"Moved SL -> ${sl_str} (id={pos_state['sl_order_id']})")
                return
            self._audit_delta_log("SL_UPD", symbol, float(int_lots), False, 0, f"SL_UPD failed @ ${sl_str}: {upd.get('error', 'Unknown')}")
            self.request("DELETE", "/v2/orders", {"id": pos_state["sl_order_id"], "product_id": pid}, tag=f"SL_DEL_{symbol}")
            pos_state["sl_order_id"] = None

        place: Dict[str, Any] = {}
        cid = ""
        for attempt in range(2):
            cid = self._delta_cid(symbol, "sl")
            place = self.request("POST", "/v2/orders", {
                "product_id": pid,
                "product_symbol": symbol,
                "size": int_lots,
                "side": side,
                "order_type": "market_order",
                "stop_order_type": "stop_loss_order",
                "stop_price": sl_str,
                "stop_trigger_method": "mark_price",
                "reduce_only": True,
                "client_order_id": cid,
            }, tag=f"SL_PLACE_{symbol}")
            if place.get("success") and isinstance(place.get("result"), dict):
                oid = place["result"].get("id")
                pos_state["sl_order_id"] = oid
                pos_state["exchange_sl_price"] = target_sl
                pos_state["sl_order_lots"] = int_lots
                self._audit_delta_log("SL_PLACE", symbol, float(int_lots), True, 200, f"Placed SL @ ${sl_str} (id={oid}, cid={cid})")
                return
            if attempt == 0:
                time.sleep(0.15)
        err_msg = str(place.get("error", "Unknown"))
        self._audit_delta_log("SL_PLACE", symbol, float(int_lots), False, 0, f"SL_PLACE failed @ ${sl_str}: {err_msg}")
        hub = globals().get("HUB")
        if hub is not None:
            hub.send_telegram_async(
                f"⚠️ <b>EXCHANGE SL REJECTED ({symbol})</b>\nAccount: {self.label}\nTarget SL: <code>${sl_str}</code>\nError: {err_msg}",
                kind="error",
            )

    def cancel_known_bracket_orders(self, symbol: str, pos_state: Optional[Dict[str, Any]] = None):
        """Fast pre-close cancel of known SL/TP order IDs so reduce-only market close fires immediately."""
        if self.broker_type != "DELTA" or not pos_state:
            return
        pid = PAIR_SPECS[symbol]["product_id"]
        if self.is_live_authenticated:
            if pos_state.get("sl_order_id"):
                self.request("DELETE", "/v2/orders", {"id": pos_state["sl_order_id"], "product_id": pid}, tag=f"GHOST_SL_{symbol}")
            for tp_oid in pos_state.get("tp_order_ids", []):
                if tp_oid:
                    self.request("DELETE", "/v2/orders", {"id": tp_oid, "product_id": pid}, tag=f"GHOST_TP_{symbol}")
        pos_state["sl_order_id"] = None
        pos_state["exchange_sl_price"] = None
        pos_state["tp_order_ids"] = []

    def sweep_residual_orders(self, symbol: str, sweep_ctx: str = "POST_CLOSE"):
        """Cancels any open/pending orders for this symbol on Delta Exchange and logs any swept orders."""
        if self.broker_type != "DELTA" or not self.is_live_authenticated:
            return
        pid = PAIR_SPECS[symbol]["product_id"]
        open_res = self.request("GET", f"/v2/orders?product_ids={pid}&states=open,pending", tag=f"SWEEP_GET_{symbol}")
        if not open_res.get("success"):
            self._audit_delta_log("SWEEP_ERR", symbol, 0.0, False, 0, f"[{sweep_ctx}] Failed listing orders: {open_res.get('error', 'Unknown')}")
            return
        orders = [
            o for o in (open_res.get("result") or [])
            if isinstance(o, dict) and (int(o.get("product_id") or 0) == pid or str(o.get("product_symbol") or "") == symbol)
        ]
        if not orders:
            return
        swept_desc = []
        del_fail = 0
        for o in orders:
            oid = o.get("id")
            if not oid:
                continue
            dres = self.request("DELETE", "/v2/orders", {"id": oid, "product_id": pid}, tag=f"SWEEP_DEL_{symbol}")
            ok_d = bool(dres.get("success"))
            if not ok_d:
                del_fail += 1
            otype = o.get("stop_order_type") or o.get("order_type") or "order"
            spx = o.get("stop_price") or o.get("limit_price") or ""
            swept_desc.append(f"{oid}:{otype}@{spx}{'' if ok_d else '!'}")
        self._audit_delta_log(
            "SWEEP_DEL", symbol, float(len(swept_desc)), del_fail == 0, 200 if del_fail == 0 else 0,
            f"[{sweep_ctx}] Swept {len(swept_desc)} order(s): {', '.join(swept_desc)}"
        )

    def cancel_all_symbol_orders(self, symbol: str, pos_state: Optional[Dict[str, Any]] = None):
        """Zero-Ghost Cleanup: Cancels all resting TP & SL orders for this symbol on Delta Exchange."""
        if self.broker_type != "DELTA":
            if pos_state:
                pos_state["sl_order_id"] = None
                pos_state["exchange_sl_price"] = None
                pos_state["tp_order_ids"] = []
            return
        self.cancel_known_bracket_orders(symbol, pos_state)
        self.sweep_residual_orders(symbol)

    def fetch_latest_fill(self, symbol: str, since_ts: int, close_side: Optional[str] = None, ref_px: float = 0.0) -> Optional[Dict[str, Any]]:
        """Query /v2/fills?product_ids=... with strict symbol & market-price bounds (blocks cross-symbol fill contamination)."""
        if self.broker_type != "DELTA" or not self.is_live_authenticated:
            return None
        pid = PAIR_SPECS[symbol]["product_id"]
        res = self.request("GET", f"/v2/fills?product_ids={pid}&page_size=20", tag=f"FILLS_{symbol}")
        if not res.get("success"):
            return None
        fills = res.get("result") or []
        best_fill = None
        best_ts = -1
        want_side = str(close_side or "").strip().lower()
        hub = globals().get("HUB")
        mkt_ref = float(ref_px or (hub.markets[symbol].last_price if (hub and symbol in hub.markets) else 0.0) or 0.0)
        for f in fills:
            if not isinstance(f, dict):
                continue
            f_pid = int(f.get("product_id") or 0)
            f_sym = str(f.get("product_symbol") or "").strip().upper()
            if (f_pid and f_pid != pid) or (f_sym and f_sym != symbol):
                continue
            if not f_pid and not f_sym:
                continue
            f_side = str(f.get("side") or "").strip().lower()
            if want_side and f_side and f_side != want_side:
                continue
            raw_t = f.get("created_at", f.get("timestamp", 0))
            f_ts = 0
            if isinstance(raw_t, (int, float)):
                f_ts = int(raw_t // 1_000_000) if raw_t > 10_000_000_000 else int(raw_t)
            elif isinstance(raw_t, str) and raw_t:
                try:
                    dt_f = datetime.fromisoformat(raw_t.replace("Z", "+00:00"))
                    f_ts = int(dt_f.timestamp())
                except Exception:
                    f_ts = 0
            if f_ts and f_ts < since_ts - 5:
                continue
            try:
                px = float(f.get("price", 0.0))
            except Exception:
                px = 0.0
            if px <= 0:
                continue
            if mkt_ref > 0 and (px < 0.35 * mkt_ref or px > 2.85 * mkt_ref):
                continue
            if f_ts >= best_ts:
                best_ts = f_ts
                paid_comm = f.get("paid_commission")
                raw_comm = f.get("commission")
                if paid_comm is not None and abs(float(paid_comm or 0.0)) > 0:
                    comm_usd = abs(float(paid_comm))
                elif raw_comm is not None and abs(float(raw_comm or 0.0)) > 0:
                    comm_usd = round(abs(float(raw_comm)) * DELTA_GST_MULT, 4)
                else:
                    comm_usd = 0.0
                meta = f.get("meta_data") if isinstance(f.get("meta_data"), dict) else {}
                best_fill = {
                    "price": round(px, 2),
                    "role": str(f.get("role", "taker")).lower(),
                    "commission": comm_usd,
                    "size": int(abs(float(f.get("size", 0) or 0))),
                    "ts": f_ts,
                    "side": f_side,
                    "order_id": f.get("order_id"),
                    "client_order_id": f.get("client_order_id") or meta.get("client_order_id") or "",
                    "fill_type": str(f.get("fill_type") or ""),
                }
        return best_fill

    # --------------------------------------------------------------------------
    # PICKMYTRADE, WEBHOOK, MT5 API & TRADOVATE API PAYLOADS + DISPATCHERS
    # --------------------------------------------------------------------------
    def build_pickmytrade_payload(
        self,
        action: str,
        canonical_sym: str,
        direction: str,
        qty: float,
        ref_px: float,
        sl_dist: float,
        tp_dist: float,
        reason: str = "",
    ) -> Dict[str, Any]:
        pcfg = self.get_pair_cfg(canonical_sym)
        b_sym = pcfg["symbol"]
        tk = float(pcfg["tick_size"])
        is_long = direction == "LONG"
        qty_val = fmt_qty_json(qty)
        utc_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        px_rounded = round_to_tick(ref_px, tk)

        parsed_tpl: Optional[Dict[str, Any]] = None
        if self.pickmytrade_template_json:
            try:
                tmp = json.loads(self.pickmytrade_template_json)
                if isinstance(tmp, dict):
                    parsed_tpl = json.loads(json.dumps(tmp))
            except Exception:
                parsed_tpl = None

        use_market_pos_verbs = True
        if parsed_tpl is not None:
            raw_data_str = str(parsed_tpl.get("data", ""))
            if raw_data_str and ("action" in raw_data_str or raw_data_str.lower() in ("buy", "sell")):
                use_market_pos_verbs = False
            payload = parsed_tpl
        else:
            payload = {
                "symbol": b_sym,
                "strategy_name": self.strategy_name,
                "date": utc_iso,
                "data": "long" if is_long else "short",
                "quantity": qty_val,
                "risk_percentage": 0,
                "price": px_rounded,
                "tp": 0,
                "percentage_tp": 0,
                "dollar_tp": 0,
                "sl": 0,
                "dollar_sl": 0,
                "percentage_sl": 0,
                "trail": 0,
                "trail_stop": 0,
                "trail_trigger": 0,
                "trail_freq": 0,
                "update_tp": False,
                "update_sl": False,
                "breakeven": 0,
                "breakeven_offset": 0,
                "token": self.webhook_token,
                "pyramid": False,
                "same_direction_ignore": False,
                "reverse_order_close": bool(self.reverse_order_close),
            }

        payload["symbol"] = b_sym
        payload["date"] = utc_iso
        payload["price"] = px_rounded
        if self.strategy_name and not payload.get("strategy_name"):
            payload["strategy_name"] = self.strategy_name
        if self.webhook_token:
            payload["token"] = self.webhook_token
        payload["reverse_order_close"] = bool(self.reverse_order_close)

        if action == "CLOSE":
            payload["data"] = "flat" if use_market_pos_verbs else "close"
            payload["quantity"] = 0 if use_market_pos_verbs else qty_val
            payload["tp"] = 0
            payload["percentage_tp"] = 0
            payload["dollar_tp"] = 0
            payload["sl"] = 0
            payload["dollar_sl"] = 0
            payload["percentage_sl"] = 0
        elif action == "PARTIAL_CLOSE":
            payload["data"] = "sell" if is_long else "buy"
            payload["quantity"] = qty_val
            payload["reverse_order_close"] = False
            payload["tp"] = 0
            payload["percentage_tp"] = 0
            payload["dollar_tp"] = 0
            payload["sl"] = 0
            payload["dollar_sl"] = 0
            payload["percentage_sl"] = 0
        else:
            payload["data"] = ("long" if is_long else "short") if use_market_pos_verbs else ("buy" if is_long else "sell")
            payload["quantity"] = qty_val
            if self.sl_mode == "TEMPLATE_RAW":
                if parsed_tpl is None:
                    payload["tp"] = 0
                    payload["percentage_tp"] = 0
                    payload["sl"] = 0
                    payload["percentage_sl"] = 0
                    payload["dollar_sl"] = round(float(self.fixed_sl_pts), 2)
                    payload["dollar_tp"] = round(float(self.fixed_tp_pts), 2) if self.send_tp else 0
                elif not self.send_tp:
                    payload["tp"] = 0
                    payload["percentage_tp"] = 0
                    payload["dollar_tp"] = 0
            elif self.sl_mode == "FIXED_POINTS":
                payload["tp"] = 0
                payload["percentage_tp"] = 0
                payload["sl"] = 0
                payload["percentage_sl"] = 0
                payload["dollar_sl"] = round(float(self.fixed_sl_pts), 2)
                payload["dollar_tp"] = round(float(self.fixed_tp_pts), 2) if self.send_tp else 0
            elif self.sl_mode == "POINTS_BUFFER":
                # PickMyTrade V2 uses raw price points under dollar_sl / dollar_tp (NEVER multiply by $/pt)
                payload["tp"] = 0
                payload["percentage_tp"] = 0
                payload["sl"] = 0
                payload["percentage_sl"] = 0
                payload["dollar_sl"] = round(float(sl_dist) + float(self.sl_buffer_pts), 2)
                payload["dollar_tp"] = round(float(tp_dist), 2) if (self.send_tp and float(tp_dist) > 0) else 0
            else:  # PERCENTAGE
                payload["tp"] = 0
                payload["dollar_tp"] = 0
                payload["sl"] = 0
                payload["dollar_sl"] = 0
                payload["percentage_sl"] = round((float(sl_dist) / max(float(ref_px), 1e-6)) * 100.0, 4)
                payload["percentage_tp"] = round((float(tp_dist) / max(float(ref_px), 1e-6)) * 100.0, 4) if (self.send_tp and float(tp_dist) > 0) else 0

        if self.multiple_accounts_json:
            try:
                parsed_multi = json.loads(self.multiple_accounts_json)
                if isinstance(parsed_multi, list) and parsed_multi:
                    payload["multiple_accounts"] = parsed_multi
            except Exception:
                pass
        elif "multiple_accounts" not in payload and self.broker_account_id:
            payload["multiple_accounts"] = [{
                "token": payload.get("token", ""),
                "account_id": self.broker_account_id,
                "risk_percentage": 0,
                "quantity_multiplier": 1,
            }]
        return payload

    def build_generic_webhook_payload(
        self,
        action: str,
        canonical_sym: str,
        direction: str,
        qty: float,
        ref_px: float,
        sl_dist: float,
        tp_dist: float,
        trail_offset: float = 0.0,
        reason: str = "",
    ) -> Dict[str, Any]:
        pcfg = self.get_pair_cfg(canonical_sym)
        b_sym = pcfg["symbol"]
        pv = float(pcfg["point_value"])
        tk = float(pcfg["tick_size"])
        is_long = direction == "LONG"
        side = "buy" if is_long else "sell"
        qty_val = fmt_qty_json(qty)
        utc_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        preset = self.webhook_preset

        if preset == "TRADERSPOST":
            if action == "CLOSE":
                return {"ticker": b_sym, "action": "exit", "quantity": qty_val}
            if action == "PARTIAL_CLOSE":
                return {"ticker": b_sym, "action": "sell" if is_long else "buy", "orderType": "market", "quantity": qty_val}
            out_tp: Dict[str, Any] = {
                "ticker": b_sym,
                "action": side,
                "orderType": "market",
                "quantityType": "fixed_quantity",
                "quantity": qty_val,
                "stopLoss": {"type": "stop", "amount": round(float(sl_dist), 4)},
            }
            if float(tp_dist) > 0:
                out_tp["takeProfit"] = {"amount": round(float(tp_dist), 4)}
            return out_tp

        if preset == "PINECONNECTOR":
            if action == "CLOSE":
                cmd = f"{self.webhook_secret},{'closelong' if is_long else 'closeshort'},{b_sym}"
            elif action == "PARTIAL_CLOSE":
                cmd = f"{self.webhook_secret},{'closelongpct' if is_long else 'closeshortpct'},{b_sym},risk=50"
            elif action == "MODIFY_SL":
                cmd = f"{self.webhook_secret},{'newsltplong' if is_long else 'newsltpshort'},{b_sym},sl={round(float(trail_offset), 4)}"
            else:
                cmd = f"{self.webhook_secret},{side},{b_sym},risk={qty_val},sl={round(float(sl_dist), 4)},tp={round(float(tp_dist), 4)}"
            return {"command": cmd, "symbol": b_sym, "action": action, "quantity": qty_val}

        if preset == "CUSTOM_TEMPLATE" and self.custom_template:
            repl = {
                "{{action}}": action,
                "{{symbol}}": b_sym,
                "{{canonical_symbol}}": canonical_sym,
                "{{side}}": side,
                "{{direction}}": direction,
                "{{qty}}": str(qty_val),
                "{{quantity}}": str(qty_val),
                "{{price}}": str(round_to_tick(ref_px, tk)),
                "{{sl_dist}}": str(round(float(sl_dist), 4)),
                "{{tp_dist}}": str(round(float(tp_dist), 4)),
                "{{trail_offset}}": str(round(float(trail_offset), 4)),
                "{{dollar_sl}}": str(round(float(sl_dist) * pv, 2)),
                "{{dollar_tp}}": str(round(float(tp_dist) * pv, 2)),
                "{{token}}": self.webhook_token,
                "{{secret}}": self.webhook_secret,
                "{{account_id}}": self.broker_account_id,
                "{{reason}}": reason,
                "{{timenow}}": utc_iso,
            }
            txt = self.custom_template
            for k, v in repl.items():
                txt = txt.replace(k, v)
            try:
                parsed = json.loads(txt)
                if isinstance(parsed, dict):
                    return parsed
            except Exception:
                return {"text": txt}

        return {
            "event": action,
            "account_label": self.label,
            "canonical_symbol": canonical_sym,
            "symbol": b_sym,
            "side": side,
            "direction": direction,
            "quantity": qty_val,
            "ref_price": round_to_tick(ref_px, tk),
            "sl_dist": round(float(sl_dist), 4),
            "tp_dist": round(float(tp_dist), 4),
            "trail_offset": round(float(trail_offset), 4),
            "point_value": pv,
            "tick_size": tk,
            "reason": reason,
            "secret": self.webhook_secret,
            "timestamp_utc": utc_iso,
        }

    def build_mt5_command(
        self,
        action: str,
        canonical_sym: str,
        direction: str,
        lots: float,
        sl_dist: float,
        tp_dist: float,
        trail_offset: float = 0.0,
        reason: str = "",
    ) -> Dict[str, Any]:
        pcfg = self.get_pair_cfg(canonical_sym)
        return {
            "cmd_id": f"cmd_{int(time.time()*1000)}_{secrets.token_hex(3)}",
            "ts": int(time.time()),
            "account_id": self.id,
            "action": action,
            "symbol": pcfg["symbol"],
            "canonical_symbol": canonical_sym,
            "direction": direction,
            "lots": round(float(lots), 2),
            "sl_dist": round(float(sl_dist), 4),
            "tp_dist": round(float(tp_dist), 4),
            "trail_offset": round(float(trail_offset), 4),
            "tick_size": float(pcfg["tick_size"]),
            "max_spread_pts": round(float(self.max_spread_pts), 4),
            "magic_number": int(self.magic_number),
            "reason": reason,
        }

    def post_webhook_json(self, url: str, payload: Dict[str, Any], secret: str = "") -> Dict[str, Any]:
        if not url or not (url.startswith("http://") or url.startswith("https://")):
            return {"success": False, "http_code": 0, "response": "", "error": "Invalid webhook URL"}
        hdrs = {
            "Content-Type": "application/json",
            "User-Agent": "SyndicateMultiBroker/4.0",
        }
        if secret:
            hdrs["X-Webhook-Secret"] = secret
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=hdrs, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=8) as r:
                body = r.read().decode("utf-8", errors="replace")[:500]
                return {"success": True, "http_code": int(r.status), "response": body, "error": ""}
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")[:500]
            return {"success": False, "http_code": int(e.code), "response": body, "error": f"HTTP {e.code}: {body}"}
        except Exception as e:
            return {"success": False, "http_code": 0, "response": "", "error": str(e)}

    # --------------------------------------------------------------------------
    # DIRECT TRADOVATE REST API METHODS
    # --------------------------------------------------------------------------
    def _tradovate_base_url(self) -> str:
        return "https://live.tradovateapi.com/v1" if self.tradovate_env == "live" else "https://demo.tradovateapi.com/v1"

    def _tradovate_req(self, method: str, path: str, payload: Optional[Dict[str, Any]] = None, auth_token: str = "") -> Dict[str, Any]:
        url = self._tradovate_base_url() + path
        hdrs = {"Content-Type": "application/json", "Accept": "application/json", "User-Agent": "SyndicateMultiBroker/4.0"}
        if auth_token:
            hdrs["Authorization"] = f"Bearer {auth_token}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                txt = r.read().decode("utf-8", errors="replace")
                return {"success": True, "http_code": int(r.status), "data": json.loads(txt) if txt else {}}
        except urllib.error.HTTPError as e:
            txt = e.read().decode("utf-8", errors="replace")[:500]
            return {"success": False, "http_code": int(e.code), "error": f"HTTP {e.code}: {txt}"}
        except Exception as e:
            return {"success": False, "http_code": 0, "error": str(e)}

    def tradovate_authenticate(self, force: bool = False) -> Tuple[bool, str]:
        if not force and self.tradovate_access_token and time.time() < self.tradovate_token_expiry:
            return True, "Cached token valid"
        if not self.tradovate_user or not self.tradovate_pass or not self.tradovate_sec:
            return False, "Tradovate Username, Password, and API Secret (SEC) are required"
        try:
            cid_val = int(self.tradovate_cid or 0)
        except Exception:
            cid_val = 0
        res = self._tradovate_req("POST", "/auth/accesstokenrequest", {
            "name": self.tradovate_user,
            "password": self.tradovate_pass,
            "appId": "SyndicateMultiBroker",
            "appVersion": "1.0",
            "cid": cid_val,
            "sec": self.tradovate_sec,
            "deviceId": self.id,
        })
        if not res.get("success"):
            return False, str(res.get("error", "Tradovate auth failed"))
        d = res.get("data") or {}
        if isinstance(d, dict) and d.get("accessToken"):
            self.tradovate_access_token = str(d["accessToken"])
            self.tradovate_token_expiry = time.time() + 3600.0
            return True, f"Authenticated ({self.tradovate_env.upper()})"
        err = d.get("errorText") if isinstance(d, dict) else str(d)
        return False, str(err or "Tradovate rejected credentials / API key not enabled")

    def test_tradovate_connection(self) -> Dict[str, Any]:
        ok, msg = self.tradovate_authenticate(force=True)
        if not ok:
            return {"success": False, "error": msg}
        accts_res = self._tradovate_req("GET", "/account/list", auth_token=self.tradovate_access_token)
        if not accts_res.get("success"):
            return {"success": True, "message": msg, "accounts": []}
        alist = accts_res.get("data") if isinstance(accts_res.get("data"), list) else []
        if alist and isinstance(alist[0], dict):
            self.tradovate_resolved_acct_id = int(alist[0].get("id") or 0) or None
        return {"success": True, "message": msg, "accounts": alist}

    def _tradovate_resolve_account_id(self) -> Optional[int]:
        if self.broker_account_id:
            try:
                return int(self.broker_account_id)
            except Exception:
                pass
        if self.tradovate_resolved_acct_id:
            return self.tradovate_resolved_acct_id
        accts_res = self._tradovate_req("GET", "/account/list", auth_token=self.tradovate_access_token)
        alist = accts_res.get("data") if isinstance(accts_res.get("data"), list) else []
        for a in alist:
            if isinstance(a, dict):
                if self.broker_account_id and str(a.get("name", "")) == self.broker_account_id:
                    self.tradovate_resolved_acct_id = int(a["id"])
                    return self.tradovate_resolved_acct_id
        if alist and isinstance(alist[0], dict) and alist[0].get("id"):
            self.tradovate_resolved_acct_id = int(alist[0]["id"])
            return self.tradovate_resolved_acct_id
        return None

    def dispatch_tradovate_order(self, action: str, canonical_sym: str, direction: str, qty: float) -> Dict[str, Any]:
        ok, msg = self.tradovate_authenticate()
        if not ok:
            return {"success": False, "http_code": 0, "error": msg}
        acct_int = self._tradovate_resolve_account_id()
        if not acct_int:
            return {"success": False, "http_code": 0, "error": "Tradovate accountId could not be resolved"}
        b_sym = self.get_pair_cfg(canonical_sym)["symbol"]
        if action == "CLOSE":
            c_res = self._tradovate_req("GET", f"/contract/find?name={b_sym}", auth_token=self.tradovate_access_token)
            cid = (c_res.get("data") or {}).get("id") if isinstance(c_res.get("data"), dict) else None
            if not cid:
                return {"success": False, "http_code": 0, "error": f"Contract {b_sym} not found on Tradovate"}
            return self._tradovate_req("POST", "/order/liquidateposition", {
                "accountId": acct_int,
                "contractId": int(cid),
                "admin": False,
            }, auth_token=self.tradovate_access_token)
        tv_action = "Buy" if ((direction == "LONG") != (action == "PARTIAL_CLOSE")) else "Sell"
        return self._tradovate_req("POST", "/order/placeorder", {
            "accountSpec": self.broker_account_id or self.tradovate_user,
            "accountId": acct_int,
            "action": tv_action,
            "symbol": b_sym,
            "orderQty": max(1, int(round(float(qty)))),
            "orderType": "Market",
            "isAutomated": True,
        }, auth_token=self.tradovate_access_token)

    # --------------------------------------------------------------------------
    # UNIFIED DISPATCH FACADE FOR NON-DELTA & MULTI-BROKER ACTIONS
    # --------------------------------------------------------------------------
    def dispatch_broker_action(
        self,
        action: str,
        canonical_sym: str,
        direction: str,
        qty: float,
        ref_px: float,
        sl_dist: float,
        tp_dist: float = 0.0,
        trail_offset: float = 0.0,
        reason: str = "",
    ) -> Dict[str, Any]:
        pcfg = self.get_pair_cfg(canonical_sym)
        b_sym = pcfg["symbol"]

        if self.broker_type == "PICKMYTRADE":
            if action == "MODIFY_SL":
                # PickMyTrade manages OCO bracket; Brain runs 1s RAM failsafe trail & fires CLOSE on hit
                return {"success": True, "http_code": 0, "payload": {"note": "RAM trail updated; OCO active on Tradovate"}, "skipped": True}
            payload = self.build_pickmytrade_payload(action, canonical_sym, direction, qty, ref_px, sl_dist, tp_dist, reason=reason)
            if not self.is_live_authenticated:
                HUB.record_dispatch_log(self, action, b_sym, qty, True, 0, f"[PAPER] {json.dumps(payload)[:180]}")
                return {"success": True, "http_code": 0, "payload": payload, "paper": True}
            res = self.post_webhook_json(self.webhook_url, payload)
            HUB.record_dispatch_log(
                self, action, b_sym, qty, bool(res.get("success")),
                int(res.get("http_code", 0)),
                res.get("error") or res.get("response") or json.dumps(payload)[:180],
            )
            if not res.get("success"):
                HUB.send_telegram_async(
                    f"⚠️ <b>PICKMYTRADE ERROR ({b_sym})</b>\nAccount: {self.label}\nAction: {action}\n{res.get('error')}",
                    kind="error",
                )
            return {**res, "payload": payload}

        if self.broker_type == "WEBHOOK":
            payload = self.build_generic_webhook_payload(action, canonical_sym, direction, qty, ref_px, sl_dist, tp_dist, trail_offset, reason=reason)
            if not self.is_live_authenticated:
                HUB.record_dispatch_log(self, action, b_sym, qty, True, 0, f"[PAPER] {json.dumps(payload)[:180]}")
                return {"success": True, "http_code": 0, "payload": payload, "paper": True}
            res = self.post_webhook_json(self.webhook_url, payload, secret=self.webhook_secret)
            HUB.record_dispatch_log(
                self, action, b_sym, qty, bool(res.get("success")),
                int(res.get("http_code", 0)),
                res.get("error") or res.get("response") or json.dumps(payload)[:180],
            )
            if not res.get("success"):
                HUB.send_telegram_async(
                    f"⚠️ <b>WEBHOOK ERROR ({b_sym})</b>\nAccount: {self.label}\nAction: {action}\n{res.get('error')}",
                    kind="error",
                )
            return {**res, "payload": payload}

        if self.broker_type == "MT5_API":
            cmd = self.build_mt5_command(action, canonical_sym, direction, qty, sl_dist, tp_dist, trail_offset, reason=reason)
            if not self.is_live_authenticated:
                HUB.record_dispatch_log(self, action, b_sym, qty, True, 0, f"[PAPER] {json.dumps(cmd)[:180]}")
                return {"success": True, "http_code": 0, "payload": cmd, "paper": True}
            HUB.enqueue_bridge_cmd(self.id, cmd)
            if self.mt5_api_url:
                res = self.post_webhook_json(self.mt5_api_url, cmd, secret=self.bridge_token)
                HUB.record_dispatch_log(
                    self, action, b_sym, qty, bool(res.get("success")),
                    int(res.get("http_code", 0)),
                    res.get("error") or f"MT5 API + Queue ({cmd['cmd_id']})",
                )
                return {**res, "payload": cmd}
            HUB.record_dispatch_log(self, action, b_sym, qty, True, 200, f"Queued for MT5 Bridge ({cmd['cmd_id']})")
            return {"success": True, "http_code": 200, "payload": cmd}

        if self.broker_type == "TRADOVATE_API":
            if action == "MODIFY_SL":
                return {"success": True, "http_code": 0, "skipped": True}
            if not self.is_live_authenticated:
                HUB.record_dispatch_log(self, action, b_sym, qty, True, 0, f"[PAPER] TRADOVATE {action} {direction} {qty} {b_sym}")
                return {"success": True, "http_code": 0, "paper": True}
            res = self.dispatch_tradovate_order(action, canonical_sym, direction, qty)
            HUB.record_dispatch_log(
                self, action, b_sym, qty, bool(res.get("success")),
                int(res.get("http_code", 0)),
                res.get("error") or json.dumps(res.get("data", {}))[:180],
            )
            if not res.get("success"):
                HUB.send_telegram_async(
                    f"⚠️ <b>TRADOVATE API ERROR ({b_sym})</b>\nAccount: {self.label}\nAction: {action}\n{res.get('error')}",
                    kind="error",
                )
            return res

        return {"success": True, "http_code": 0}


# ==============================================================================
# IN-MEMORY 3-ASSET MARKET & MULTI-BROKER ACCOUNT STATE (0 MB DISK TICK BLOAT)
# ==============================================================================
class PairRamBuffer:
    def __init__(self, symbol: str, max_bars: int = 26000):
        self.symbol = symbol
        self.bars_1m: deque = deque(maxlen=max_bars)
        self.l2_depth: Dict[str, Any] = {
            "bids": [],
            "asks": [],
            "ratio": 1.0,
            "ratio_10": 1.0,
            "l2_max": 1.15,
            "imbalance": 0.0,
            "spread": PAIR_SPECS[symbol]["default_spread"],
            "timestamp": 0.0,
        }
        self.cur_l2_min_ts: int = 0
        self.cur_l2_samples: List[Tuple[float, float, float, float]] = []
        self.bar_l2_map: Dict[int, Dict[str, Any]] = {}
        self.last_1m_l2: Optional[Dict[str, Any]] = None
        self.last_price: float = 0.0
        self.cur_min: int = -1
        self.cur_min_ts: int = 0
        self.cur_bar: Optional[Dict[str, Any]] = None
        self.prev_fallback_bar: Optional[Dict[str, Any]] = None
        self.bar_vol_sum: float = 0.0
        self.bar_ticks: int = 0
        self.last_closed_min_ts: int = 0
        self.last_official_vol: float = 1000.0
        self.last_ctx: Optional[Dict[str, Any]] = None
        self.cooldown_until_ts: int = 0
        self.specialist_cd_until: Dict[str, int] = {}
        self.last_liq_sig_ts: int = 0
        # Cycle-8 Alpha Hybrid Persistent Cooldowns, Daily SL Caps & Seeded Multi-TF History
        self.seed_tf_bars: Dict[str, List[Dict[str, Any]]] = {"15m": [], "30m": [], "1h": [], "4h": [], "1d": []}
        self.c8_pa_sl_until: int = 0
        self.c8_l2_sl_until: int = 0
        self.c8_pod_sl_until: Dict[str, int] = {}
        self.c8_day_sls_pa: Dict[str, int] = {}
        self.c8_day_sls_l2: Dict[str, int] = {}
        self.c8_day_l2_trades: Dict[str, int] = {}
        self.c8_last_l2_pod_ts: Dict[str, int] = {}
        self.c8_last_l2_any_ts: int = 0
        self.last_close_bar_ts: int = -1

    def finalize_l2_minute(self, min_ts: int, persist_disk: bool = True) -> Optional[Dict[str, Any]]:
        if min_ts <= 0 or not self.cur_l2_samples:
            return self.bar_l2_map.get(min_ts)
        samples = list(self.cur_l2_samples)
        self.cur_l2_samples.clear()
        n_s = len(samples)
        r5_mean = round(sum(x[0] for x in samples) / n_s, 4)
        r10_mean = round(sum(x[1] for x in samples) / n_s, 4)
        l2_max = round(
            max(max(x[0], x[1], 1.0 / max(x[0], 0.1), 1.0 / max(x[1], 0.1)) for x in samples),
            3,
        )
        imb_mean = round(sum(x[2] for x in samples) / n_s, 4)
        sp_mean = round(sum(x[3] for x in samples) / n_s, 4)
        agg = {
            "time": int(min_ts),
            "ratio": r5_mean,
            "ratio_10": r10_mean,
            "l2_max": l2_max,
            "imbalance": imb_mean,
            "spread": sp_mean,
            "samples": n_s,
            "from_live_1s": True,
        }
        self.bar_l2_map[int(min_ts)] = agg
        self.last_1m_l2 = agg
        cutoff = int(min_ts) - 7200
        if len(self.bar_l2_map) > 150:
            for k in [k for k in self.bar_l2_map.keys() if k < cutoff]:
                self.bar_l2_map.pop(k, None)
        if persist_disk and n_s >= 3:
            try:
                if os.path.exists(L2_1M_HISTORY_PATH) and os.path.getsize(L2_1M_HISTORY_PATH) > 12 * 1024 * 1024:
                    os.replace(L2_1M_HISTORY_PATH, L2_1M_HISTORY_PATH + ".prev")
                row_json = json.dumps({"sym": self.symbol, **agg})
                with open(L2_1M_HISTORY_PATH, "a", encoding="utf-8") as f:
                    f.write(row_json + "\n")
            except Exception:
                pass
        return agg

    def update_l2(self, bids: List[List[float]], asks: List[List[float]], now_ts: Optional[float] = None):
        ts_val = float(now_ts if now_ts is not None else time.time())
        bid5 = sum(b[1] for b in bids[:5]) if bids else 1.0
        ask5 = sum(a[1] for a in asks[:5]) if asks else 1.0
        bid10 = sum(b[1] for b in bids[:10]) if bids else 1.0
        ask10 = sum(a[1] for a in asks[:10]) if asks else 1.0
        mbw10 = max((b[1] for b in bids[:10]), default=0.0)
        maw10 = max((a[1] for a in asks[:10]), default=0.0)
        r5 = round(bid5 / ask5, 3) if ask5 > 0 else 1.0
        r10 = round(bid10 / ask10, 3) if ask10 > 0 else 1.0
        imb = round((bid10 - ask10) / max(bid10 + ask10, 1e-6), 4)
        spread = round(max(0.01, asks[0][0] - bids[0][0]), 2) if (bids and asks) else PAIR_SPECS[self.symbol]["default_spread"]
        self.l2_depth = {
            "bids": bids[:10],
            "asks": asks[:10],
            "ratio": round(r5, 2),
            "ratio_10": round(r10, 2),
            "l2_max": round(max(r5, r10, 1.0 / max(r5, 0.1), 1.0 / max(r10, 0.1)), 2),
            "imbalance": round(imb, 3),
            "spread": spread,
            "max_bid_wall_10": round(mbw10, 4),
            "max_ask_wall_10": round(maw10, 4),
            "timestamp": ts_val,
        }
        min_ts = (int(ts_val) // 60) * 60
        if self.cur_l2_min_ts > 0 and min_ts > self.cur_l2_min_ts and self.cur_l2_samples:
            self.finalize_l2_minute(self.cur_l2_min_ts)
        self.cur_l2_min_ts = min_ts
        # Filter extreme empty-book spread glitches from polluting the 1-minute entry L2 mean
        if spread <= PAIR_SPECS[self.symbol]["max_spread"] * 2.0:
            self.cur_l2_samples.append((r5, r10, imb, spread))

    def append_bar(self, bar: Dict[str, Any]):
        b_ts = int(bar.get("time", 0))
        if self.bars_1m and b_ts > 0:
            prev_ts = int(self.bars_1m[-1].get("time", 0))
            if b_ts == prev_ts:
                self.bars_1m[-1] = bar
                self.last_price = float(bar["close"])
                return
            if b_ts < prev_ts:
                return
        self.bars_1m.append(bar)
        self.last_price = float(bar["close"])


class UnifiedFloorHub:
    def __init__(self):
        self.lock = threading.RLock()
        self.engine_paused: bool = False
        self.c8_enable_l2_coexec: bool = os.getenv("C8_ENABLE_L2_COEXEC", "1").strip() not in ("0", "false", "False")
        self.pair_states: Dict[str, str] = {s: "RUNNING" for s in PAIRS}
        self.pair_allow_1m: Dict[str, bool] = {s: True for s in PAIRS}
        self.markets: Dict[str, PairRamBuffer] = {s: PairRamBuffer(s) for s in PAIRS}
        self.accounts: List[MultiBrokerAccountClient] = []
        self.open_positions: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self.opening_inflight: Dict[Tuple[str, str], float] = {}
        self.closed_trades: deque = deque(maxlen=1000)
        self.dispatch_logs: deque = deque(maxlen=250)
        self.bridge_queues: Dict[str, deque] = {}
        self.admin_password: str = ENV_CFG["ADMIN_PASSWORD"]
        self.inbound_webhook_token: str = ENV_CFG["INBOUND_WEBHOOK_TOKEN"] or secrets.token_urlsafe(24)
        self.active_sessions: Dict[str, float] = {}
        self.login_failures: Dict[str, List[float]] = {}
        self.telegram: Dict[str, Any] = {
            "bot_token": ENV_CFG["TELEGRAM_BOT_TOKEN"],
            "chat_id": ENV_CFG["TELEGRAM_CHAT_ID"],
            "daily_summary_ist": ENV_CFG["TELEGRAM_DAILY_IST"] or "23:55",
            "alert_scope": "DEFAULT_ONLY",
            "alert_open": True,
            "alert_partial": True,
            "alert_close": True,
            "alert_daily": True,
            "alert_error": True,
        }
        self._tg_dedup: Dict[str, float] = {}
        self._tg_close_buf: Dict[Tuple[str, str], List[Tuple[Dict[str, Any], MultiBrokerAccountClient]]] = {}
        self._tg_trail_buf: Dict[Tuple[str, str, str], List[Tuple[Dict[str, Any], MultiBrokerAccountClient]]] = {}
        self.last_daily_summary_date: str = ""
        self.executor = ThreadPoolExecutor(max_workers=10)
        self.load_runtime_config()
        self.load_journal()

    def record_dispatch_log(self, acct: MultiBrokerAccountClient, action: str, sym: str, qty: float, ok: bool, code: int, msg: str):
        with self.lock:
            self.dispatch_logs.appendleft({
                "id": f"dl_{int(time.time()*1000)}_{len(self.dispatch_logs)}",
                "time_ist": fmt_ist_datetime(),
                "account_id": acct.id,
                "account_label": acct.label,
                "broker_type": acct.broker_type,
                "action": action,
                "symbol": sym,
                "qty": fmt_qty_json(qty),
                "success": ok,
                "http_code": code,
                "summary": str(msg)[:240],
            })

    def enqueue_bridge_cmd(self, acct_id: str, cmd: Dict[str, Any]):
        with self.lock:
            q = self.bridge_queues.setdefault(acct_id, deque(maxlen=100))
            q.append(cmd)

    def pop_bridge_cmds(self, acct_id: str) -> List[Dict[str, Any]]:
        with self.lock:
            q = self.bridge_queues.get(acct_id)
            if not q:
                return []
            items = list(q)
            q.clear()
            return items

    def load_runtime_config(self):
        if os.path.exists(MULTIBROKER_CONFIG_PATH):
            try:
                with open(MULTIBROKER_CONFIG_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if data.get("admin_password"):
                    self.admin_password = str(data["admin_password"])
                if data.get("inbound_webhook_token"):
                    self.inbound_webhook_token = str(data["inbound_webhook_token"])
                if isinstance(data.get("pair_states"), dict):
                    for s in PAIRS:
                        if s in data["pair_states"]:
                            self.pair_states[s] = str(data["pair_states"][s])
                if isinstance(data.get("pair_allow_1m"), dict):
                    for s in PAIRS:
                        if s in data["pair_allow_1m"]:
                            self.pair_allow_1m[s] = bool(data["pair_allow_1m"][s])
                if isinstance(data.get("specialist_cd_until"), dict):
                    now_epoch = int(time.time())
                    for s in PAIRS:
                        raw_cds = data["specialist_cd_until"].get(s)
                        if isinstance(raw_cds, dict):
                            self.markets[s].specialist_cd_until = {
                                str(k): int(v) for k, v in raw_cds.items() if int(v or 0) > now_epoch
                            }
                if isinstance(data.get("c8_state"), dict):
                    now_ep = int(time.time())
                    today_u = datetime.now(timezone.utc).strftime("%Y-%m-%d")
                    for s in PAIRS:
                        st_s = data["c8_state"].get(s)
                        if isinstance(st_s, dict):
                            m_s = self.markets[s]
                            m_s.c8_pa_sl_until = int(st_s.get("pa_sl_until", 0) or 0)
                            m_s.c8_l2_sl_until = int(st_s.get("l2_sl_until", 0) or 0)
                            m_s.cooldown_until_ts = max(m_s.cooldown_until_ts, m_s.c8_pa_sl_until)
                            if isinstance(st_s.get("pod_sl_until"), dict):
                                m_s.c8_pod_sl_until = {
                                    str(k): int(v) for k, v in st_s["pod_sl_until"].items() if int(v or 0) > now_ep - 86400
                                }
                            if isinstance(st_s.get("day_sls_pa"), dict):
                                m_s.c8_day_sls_pa = {
                                    str(k): int(v) for k, v in st_s["day_sls_pa"].items() if str(k) >= today_u
                                }
                            if isinstance(st_s.get("day_sls_l2"), dict):
                                m_s.c8_day_sls_l2 = {
                                    str(k): int(v) for k, v in st_s["day_sls_l2"].items() if str(k) >= today_u
                                }
                            if isinstance(st_s.get("day_l2_trades"), dict):
                                m_s.c8_day_l2_trades = {
                                    str(k): int(v) for k, v in st_s["day_l2_trades"].items() if str(k) >= today_u
                                }
                if "c8_enable_l2_coexec" in data:
                    self.c8_enable_l2_coexec = bool(data["c8_enable_l2_coexec"])
                self.engine_paused = bool(data.get("engine_paused", False))
                if isinstance(data.get("telegram"), dict):
                    self.telegram.update(data["telegram"])
                    # Enforce single Default Delta account alerts (upgrade legacy CONSOLIDATED scope)
                    if str(self.telegram.get("alert_scope", "")).upper() in ("", "CONSOLIDATED"):
                        self.telegram["alert_scope"] = "DEFAULT_ONLY"
                accts = data.get("accounts", [])
                if isinstance(accts, list) and accts:
                    self.accounts = [MultiBrokerAccountClient(a, ENV_CFG["DELTA_BASE_URL"]) for a in accts]
                saved_open = data.get("open_positions", [])
                if isinstance(saved_open, list) and saved_open:
                    valid_ids = {a.id for a in self.accounts}
                    for p in saved_open:
                        if isinstance(p, dict):
                            aid = str(p.get("account_id") or "")
                            sym = str(p.get("symbol") or "")
                            if aid in valid_ids and sym in PAIRS:
                                if not p.get("chart_entry_price") and p.get("entry_price"):
                                    p["chart_entry_price"] = float(p["entry_price"])
                                self.open_positions[(aid, sym)] = p
            except Exception as e:
                print(f"[CONFIG LOAD NOTICE] {e}")

        if not any(a.broker_type == "DELTA" for a in self.accounts):
            default_mode = "LIVE" if (ENV_CFG["DELTA_API_KEY"] and ENV_CFG["DELTA_API_SECRET"]) else "PAPER"
            delta_default = MultiBrokerAccountClient({
                "id": "acct_default",
                "label": "Primary Delta Account",
                "broker_type": "DELTA",
                "sizing_mode": "RISK_USD",
                "entry_order_mode": "MARKET",
                "delta_account_id": ENV_CFG["DELTA_ACCOUNT_ID"] or "PRIMARY-01",
                "api_key": ENV_CFG["DELTA_API_KEY"],
                "api_secret": ENV_CFG["DELTA_API_SECRET"],
                "mode": default_mode,
                "leverage": ENV_CFG["LEVERAGE"],
                "risk_usd": ENV_CFG["FIXED_RISK_USD"],
                "enabled_pairs": list(PAIRS),
                "liq_guard": True,
                "is_default": True,
                "wallet_balance_usd": 100.0,
                "free_margin_usd": 100.0,
            }, ENV_CFG["DELTA_BASE_URL"])
            self.accounts.insert(0, delta_default)
            self.enforce_delta_default()
            self.save_runtime_config()
        else:
            self.enforce_delta_default()

    def enforce_delta_default(self):
        """Ensures ONLY a DELTA account is ever marked is_default for public dashboard calculations."""
        found_default = False
        for a in self.accounts:
            if a.broker_type != "DELTA":
                a.is_default = False
            elif a.is_default:
                if not found_default:
                    found_default = True
                else:
                    a.is_default = False
        if not found_default:
            for a in self.accounts:
                if a.broker_type == "DELTA":
                    a.is_default = True
                    break

    def save_runtime_config(self):
        with self.lock:
            self.enforce_delta_default()
            now_epoch = int(time.time())
            spec_cds = {
                s: {k: int(v) for k, v in self.markets[s].specialist_cd_until.items() if int(v) > now_epoch}
                for s in PAIRS
            }
            c8_st = {
                s: {
                    "pa_sl_until": int(self.markets[s].c8_pa_sl_until),
                    "l2_sl_until": int(self.markets[s].c8_l2_sl_until),
                    "pod_sl_until": {k: int(v) for k, v in self.markets[s].c8_pod_sl_until.items() if int(v) > now_epoch - 3600},
                    "day_sls_pa": dict(self.markets[s].c8_day_sls_pa),
                    "day_sls_l2": dict(self.markets[s].c8_day_sls_l2),
                    "day_l2_trades": dict(self.markets[s].c8_day_l2_trades),
                }
                for s in PAIRS
            }
            payload = {
                "admin_password": self.admin_password,
                "inbound_webhook_token": self.inbound_webhook_token,
                "engine_paused": self.engine_paused,
                "c8_enable_l2_coexec": self.c8_enable_l2_coexec,
                "pair_states": self.pair_states,
                "pair_allow_1m": self.pair_allow_1m,
                "specialist_cd_until": spec_cds,
                "c8_state": c8_st,
                "telegram": self.telegram,
                "accounts": [a.to_storage_dict() for a in self.accounts],
                "open_positions": [dict(p) for p in self.open_positions.values()],
            }
            try:
                with open(MULTIBROKER_CONFIG_PATH, "w", encoding="utf-8") as f:
                    json.dump(payload, f, indent=2)
            except Exception as e:
                print(f"[CONFIG SAVE ERROR] {e}")

    def load_journal(self):
        if os.path.exists(MULTIBROKER_JOURNAL_PATH):
            try:
                with open(MULTIBROKER_JOURNAL_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, list):
                    migrated_v6 = False
                    paper_delta_ids = {a.id for a in self.accounts if a.broker_type == "DELTA" and a.mode == "PAPER"}
                    maker_accts = {a.id: (a.entry_order_mode == "MAKER_CHASER") for a in self.accounts if a.broker_type == "DELTA"}
                    def_acct = self.get_default_account()
                    def_id = def_acct.id if def_acct else "acct_default"

                    for idx, t in enumerate(data[-1000:], 1):
                        if not isinstance(t, dict):
                            continue
                        t["id"] = idx
                        aid = str(t.get("account_id") or def_id)
                        sym = str(t.get("symbol") or "")
                        jv = int(t.get("journal_v") or 0)
                        if t.get("broker_type", "DELTA") == "DELTA" and sym in PAIR_SPECS:
                            e_px_chk = float(t.get("entry_price") or 0.0)
                            x_px_chk = float(t.get("exit_price") or 0.0)
                            sl_px_chk = float(t.get("sl_price") or 0.0)
                            if e_px_chk > 0 and x_px_chk > 0 and sl_px_chk > 0 and (x_px_chk > e_px_chk * 2.5 or x_px_chk < e_px_chk * 0.40):
                                spec_c = PAIR_SPECS[sym]
                                pv_c = float(spec_c["lot_size"])
                                qty_c = float(t.get("lots") or 0.0) * pv_c
                                s_m_c = 1.0 if str(t.get("direction") or "LONG") == "LONG" else -1.0
                                in_mk_c = maker_accts.get(aid, True)
                                in_r_c = spec_c["maker_fee"] if in_mk_c else spec_c["taker_fee"]
                                rep_px = round(sl_px_chk, 2)
                                rep_gross = round(s_m_c * (rep_px - e_px_chk) * qty_c, 2)
                                rep_fee = round((qty_c * e_px_chk * in_r_c + qty_c * rep_px * spec_c["taker_fee"]) * DELTA_GST_MULT, 2)
                                sl_d_c = max(abs(e_px_chk - sl_px_chk), 1e-6)
                                t["exit_price"] = rep_px
                                t["gross_pnl_usd"] = rep_gross
                                t["fee_usd"] = rep_fee
                                t["net_pnl_usd"] = round(rep_gross - rep_fee, 2)
                                t["r_multiple"] = round((s_m_c * (rep_px - e_px_chk)) / sl_d_c, 2)
                                if str(t.get("exit_reason") or "") == "EXCHANGE_UNEXPECTED_FLAT":
                                    t["exit_reason"] = "STOP_LOSS"
                                migrated_v6 = True
                        if jv < 6 and t.get("broker_type", "DELTA") == "DELTA" and sym in PAIR_SPECS and aid in paper_delta_ids:
                            spec = PAIR_SPECS[sym]
                            qty_u = float(t.get("lots") or 0.0) * float(spec["lot_size"])
                            e_px = float(t.get("entry_price") or 0.0)
                            x_px = float(t.get("exit_price") or e_px)
                            if qty_u > 0 and e_px > 0:
                                in_mk = maker_accts.get(aid, True)
                                ex_reason = str(t.get("exit_reason") or "")
                                out_mk = any(tag in ex_reason for tag in ("SR_CEILING_TP", "EXCHANGE_MAKER_TP"))
                                in_r = spec["maker_fee"] if in_mk else spec["taker_fee"]
                                out_r = spec["maker_fee"] if out_mk else spec["taker_fee"]
                                new_fee = round((qty_u * e_px * in_r + qty_u * x_px * out_r) * DELTA_GST_MULT, 2)
                                gross_v = round(float(t.get("gross_pnl_usd") or 0.0), 2)
                                t["fee_usd"] = new_fee
                                t["net_pnl_usd"] = round(gross_v - new_fee, 2)
                                t["journal_v"] = JOURNAL_VERSION
                                migrated_v6 = True
                        self.closed_trades.append(t)

                    if migrated_v6:
                        for a in self.accounts:
                            if a.id in paper_delta_ids and 50.0 <= float(a.wallet_balance_usd) <= 150.0:
                                a_net = sum(
                                    float(tr.get("net_pnl_usd") or 0.0)
                                    for tr in self.closed_trades
                                    if (tr.get("account_id") or def_id) == a.id
                                )
                                a.wallet_balance_usd = round(100.0 + a_net, 2)
                                a.free_margin_usd = a.wallet_balance_usd
                        try:
                            with open(MULTIBROKER_JOURNAL_PATH, "w", encoding="utf-8") as f:
                                json.dump(list(self.closed_trades), f, indent=2)
                            self.save_runtime_config()
                            print("[JOURNAL V6 MIGRATION] Reconciled PAPER Delta fees & balances to official Delta India rates.")
                        except Exception as e:
                            print(f"[JOURNAL V6 SAVE NOTICE] {e}")
            except Exception as e:
                print(f"[JOURNAL LOAD NOTICE] {e}")

    def save_trade(self, trade: Dict[str, Any]):
        with self.lock:
            trade["id"] = len(self.closed_trades) + 1
            trade["journal_v"] = JOURNAL_VERSION
            self.closed_trades.append(trade)
            try:
                with open(MULTIBROKER_JOURNAL_PATH, "w", encoding="utf-8") as f:
                    json.dump(list(self.closed_trades), f, indent=2)
            except Exception as e:
                print(f"[JOURNAL SAVE ERROR] {e}")

    def get_default_account(self) -> Optional[MultiBrokerAccountClient]:
        """Returns ONLY the Default DELTA account (never returns a non-Delta account)."""
        for a in self.accounts:
            if a.broker_type == "DELTA" and a.is_default:
                return a
        for a in self.accounts:
            if a.broker_type == "DELTA":
                return a
        return None

    def get_tickers_snapshot(self, public_only: bool = False, account_id: Optional[str] = None) -> Dict[str, Dict[str, Any]]:
        out: Dict[str, Dict[str, Any]] = {}
        def_acct = self.get_default_account()
        for s in PAIRS:
            m = self.markets[s]
            if public_only:
                in_trade = bool(def_acct and (def_acct.id, s) in self.open_positions)
            elif account_id and account_id != "ALL_ACCOUNTS":
                tid = (def_acct.id if (account_id == "DEFAULT" and def_acct) else account_id)
                in_trade = (tid, s) in self.open_positions
            else:
                in_trade = any(k[1] == s for k in self.open_positions)
            if self.engine_paused or self.pair_states.get(s) == "PAUSED":
                st = "PAUSED"
            elif in_trade:
                st = "IN TRADE"
            else:
                st = "SCANNING"
            l2_1s = round(float(m.l2_depth.get("ratio", 1.0)), 2)
            l2_1m = round(float(m.last_1m_l2["ratio"]), 2) if m.last_1m_l2 else l2_1s
            out[s] = {
                "price": round(m.last_price, 2),
                "spread": round(float(m.l2_depth.get("spread", PAIR_SPECS[s]["default_spread"])), 2),
                "ratio": l2_1s,
                "ratio_1m": l2_1m,
                "allow_1m": bool(self.pair_allow_1m.get(s, True)),
                "state": st,
            }
        return out

    def get_c8_status_snapshot(self, now_ts: Optional[int] = None) -> Dict[str, Dict[str, Any]]:
        now_ep = int(now_ts if now_ts is not None else time.time())
        today_u = datetime.fromtimestamp(now_ep, tz=timezone.utc).strftime("%Y-%m-%d")
        out: Dict[str, Dict[str, Any]] = {}
        for s in PAIRS:
            m = self.markets[s]
            spec = PAIR_SPECS[s]
            pa_cd_rem = max(0, int(max(m.c8_pa_sl_until, m.cooldown_until_ts)) - now_ep)
            l2_cd_rem = max(0, int(m.c8_l2_sl_until) - now_ep)
            active_pod_cds = sum(1 for v in m.c8_pod_sl_until.values() if int(v) > now_ep)
            out[s] = {
                "pa_cd_secs": pa_cd_rem,
                "l2_cd_secs": l2_cd_rem,
                "active_pod_cds": active_pod_cds,
                "day_pa_sls": int(m.c8_day_sls_pa.get(today_u, 0)),
                "max_pa_sls": int(spec.get("max_pa_sls_per_day", 2)),
                "day_l2_sls": int(m.c8_day_sls_l2.get(today_u, 0)),
                "max_l2_sls": int(spec.get("max_l2_sls_per_day", 2)),
                "day_l2_trades": int(m.c8_day_l2_trades.get(today_u, 0)),
                "l2_coexec_enabled": bool(self.c8_enable_l2_coexec and self.pair_allow_1m.get(s, True)),
            }
        return out

    def send_telegram(self, text: str, kind: str = "info") -> Tuple[bool, str]:
        tg = self.telegram
        token = str(tg.get("bot_token", "")).strip()
        if token.lower().startswith("bot") and ":" in token:
            token = token[3:].strip()
        chat_id = str(tg.get("chat_id", "")).strip()
        if not token or not chat_id:
            return False, "Telegram Bot Token or Chat ID not configured (enter both and click Save or Send Test Alert)"
        if kind == "open" and not tg.get("alert_open", True):
            return False, "Open alerts disabled"
        if kind == "partial" and not tg.get("alert_partial", True):
            return False, "Partial/Trail alerts disabled"
        if kind == "close" and not tg.get("alert_close", True):
            return False, "Close alerts disabled"
        if kind == "daily" and not tg.get("alert_daily", True):
            return False, "Daily summary alerts disabled"
        if kind == "error" and not tg.get("alert_error", True):
            return False, "Error alerts disabled"

        url = f"https://api.telegram.org/bot{token}/sendMessage"
        payload = json.dumps({
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }).encode("utf-8")
        req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=8) as r:
                res = json.loads(r.read().decode("utf-8"))
                if res.get("ok"):
                    return True, "Sent"
                return False, str(res.get("description", "Telegram error"))
        except urllib.error.HTTPError as e:
            err_raw = e.read().decode("utf-8", errors="replace")
            desc = err_raw
            try:
                desc = str(json.loads(err_raw).get("description") or err_raw)
            except Exception:
                pass
            if "chat not found" in desc.lower():
                return False, "Telegram: Chat not found — open your Bot in Telegram and press Start (/start) first!"
            if e.code == 401 or "unauthorized" in desc.lower():
                return False, "Telegram: Invalid Bot Token — copy the exact token from @BotFather."
            return False, f"Telegram HTTP {e.code}: {desc}"
        except Exception as e:
            return False, str(e)

    def send_telegram_async(self, text: str, kind: str = "info"):
        self.executor.submit(self.send_telegram, text, kind)

    def account_matches_telegram_scope(self, acct: MultiBrokerAccountClient) -> bool:
        """Strictly sends Telegram alerts ONLY for the Default DELTA account (no multi-account clutter)."""
        def_a = self.get_default_account()
        if not def_a or acct.id != def_a.id or acct.broker_type != "DELTA":
            return False
        scope = str(self.telegram.get("alert_scope", "DEFAULT_ONLY")).upper()
        if scope == "LIVE_ONLY":
            return acct.mode == "LIVE"
        return True

    def queue_trail_or_partial_telegram(
        self,
        event_kind: str,
        milestone_key: str,
        title_label: str,
        pos: Dict[str, Any],
        acct: MultiBrokerAccountClient,
        detail_str: str,
    ):
        """Sends a single Agentic-Brain formatted Trailing SL / Partial TP alert for the Default Delta account."""
        if not self.account_matches_telegram_scope(acct):
            return
        sym = str(pos["symbol"])
        direc = str(pos["direction"])
        side_word = "BUY" if direc == "LONG" else "SELL"
        dedup_k = f"{event_kind}|{sym}|{direc}|{milestone_key}"
        with self.lock:
            now_f = time.time()
            if len(self._tg_dedup) > 300:
                for dk in [k for k, ts_v in self._tg_dedup.items() if now_f - ts_v > 14400]:
                    self._tg_dedup.pop(dk, None)
            if dedup_k in self._tg_dedup:
                return
            self._tg_dedup[dedup_k] = now_f

        j_url = ENV_CFG["PUBLIC_JOURNAL_URL"]
        e_px = float(pos["entry_price"])
        cur_sl = float(pos["cur_sl"])
        live_px = float(pos.get("current_price", e_px))
        lots_v = pos.get("lots", 0)

        if event_kind == "PARTIAL":
            msg = (
                f"🎯 <b>PARTIAL TP EXECUTED ({title_label})</b>\n"
                f"{TG_DIVIDER}\n"
                f"📌 <b>Asset:</b> <code>{sym} ({side_word})</code>\n"
                f"💵 <b>Entry Price:</b> <code>${e_px:,.2f}</code>\n"
                f"🏁 <b>Scale Out:</b> <code>{detail_str}</code>\n"
                f"🛑 <b>Protected SL:</b> <code>${cur_sl:,.2f}</code>\n"
                f"🕒 <b>Time:</b> <code>{fmt_ist_datetime_sec()}</code>\n"
                f"{TG_DIVIDER}\n"
                f"🔗 <a href=\"{j_url}\">Open Live Trading Journal</a>"
            )
        else:
            msg = (
                f"🛡️ <b>{title_label}</b>\n"
                f"{TG_DIVIDER}\n"
                f"📌 <b>Asset:</b> <code>{sym} ({side_word})</code>\n"
                f"💵 <b>Entry Price:</b> <code>${e_px:,.2f}</code>\n"
                f"📈 <b>Live Price:</b> <code>${live_px:,.2f}</code>\n"
                f"🛑 <b>Protected SL:</b> <code>{detail_str}</code>\n"
                f"📦 <b>Lots:</b> <code>{lots_v} Lots</code>\n"
                f"🕒 <b>Time:</b> <code>{fmt_ist_datetime_sec()}</code>\n"
                f"{TG_DIVIDER}\n"
                f"🔗 <a href=\"{j_url}\">Open Live Trading Journal</a>"
            )
        self.send_telegram_async(msg, kind="partial")

    def queue_close_telegram(self, closed_row: Dict[str, Any], acct: MultiBrokerAccountClient):
        """Sends a single Agentic-Brain formatted Trade Closed alert strictly for the Default Delta account."""
        if not self.account_matches_telegram_scope(acct):
            return
        sym = str(closed_row["symbol"])
        direc = str(closed_row["direction"])
        side_word = "BUY" if direc == "LONG" else "SELL"
        net_v = float(closed_row.get("net_pnl_usd", 0.0))
        r_v = float(closed_row.get("r_multiple", 0.0))
        e_px = float(closed_row.get("entry_price", 0.0))
        x_px = float(closed_row.get("exit_price", 0.0))
        raw_reason = str(closed_row.get("exit_reason") or "EXIT")
        hdr_reason = raw_reason.replace("_", " ")
        hdr_icon = "🟢" if net_v >= 0 else "🛑"
        j_url = ENV_CFG["PUBLIC_JOURNAL_URL"]

        msg = (
            f"{hdr_icon} <b>TRADE CLOSED ({hdr_reason})</b>\n"
            f"{TG_DIVIDER}\n"
            f"📌 <b>Asset:</b> <code>{sym} ({side_word})</code>\n"
            f"💵 <b>Entry Price:</b> <code>${e_px:,.2f}</code>\n"
            f"🏁 <b>Exit Price:</b> <code>${x_px:,.2f} ({r_v:+.2f}R)</code>\n"
            f"📊 <b>Net Realized P&amp;L:</b> <b>{fmt_usd_inr_html(net_v)}</b>\n"
            f"📝 <b>Reason:</b> <code>{raw_reason}</code>\n"
            f"🕒 <b>Time:</b> <code>{fmt_ist_datetime_sec()}</code>\n"
            f"{TG_DIVIDER}\n"
            f"🔗 <a href=\"{j_url}\">Open Live Trading Journal</a>"
        )
        self.send_telegram_async(msg, kind="close")

    def check_ist_daily_summary(self):
        tg = self.telegram
        if not tg.get("bot_token") or not tg.get("chat_id") or not tg.get("alert_daily", True):
            return
        dt_ist = now_ist()
        cur_hm = dt_ist.strftime("%H:%M")
        cur_date = dt_ist.strftime("%Y-%m-%d")
        target_hm = str(tg.get("daily_summary_ist", "23:55")).strip()
        if cur_hm == target_hm and self.last_daily_summary_date != cur_date:
            self.last_daily_summary_date = cur_date
            def_acct = self.get_default_account()
            if not def_acct:
                return
            def_id = def_acct.id
            day_trades = [t for t in self.closed_trades if t.get("date_ist") == cur_date and t.get("account_id") == def_id]
            wins = sum(1 for t in day_trades if float(t.get("net_pnl_usd", 0)) > 0)
            gross = sum(float(t.get("gross_pnl_usd", 0)) for t in day_trades)
            fees = sum(float(t.get("fee_usd", 0)) for t in day_trades)
            net = sum(float(t.get("net_pnl_usd", 0)) for t in day_trades)
            j_url = ENV_CFG["PUBLIC_JOURNAL_URL"]
            msg = (
                f"🧠 <b>AGENTIC BRAIN • IST DAILY SUMMARY</b>\n\n"
                f"{'🟢' if net >= 0 else '🛑'} <b>SESSION REPORT ({cur_date})</b>\n"
                f"{TG_DIVIDER}\n"
                f"📌 <b>Account:</b> <code>{def_acct.label}</code>\n"
                f"📦 <b>Trades Closed:</b> <code>{len(day_trades)} ({wins}W / {len(day_trades)-wins}L)</code>\n"
                f"💵 <b>Gross P&amp;L:</b> <code>{gross:+.2f} USD</code>\n"
                f"🧾 <b>Brokerage Fees:</b> <code>-${fees:,.2f} USD</code>\n"
                f"📊 <b>Net Realized P&amp;L:</b> <b>{fmt_usd_inr_html(net)}</b>\n"
                f"{TG_DIVIDER}\n"
                f"🔗 <a href=\"{j_url}\">Open Live Trading Journal</a>"
            )
            self.send_telegram_async(msg, kind="daily")


HUB = UnifiedFloorHub()


# ==============================================================================
# CAUSAL 1-MINUTE MULTI-ASSET FEATURE & INDICATOR ENGINE (IN-MEMORY)
# ==============================================================================
def _ema_series(series: List[float], period: int) -> List[float]:
    if not series:
        return [0.0]
    k = 2.0 / (period + 1.0)
    out = [series[0]]
    for val in series[1:]:
        out.append(val * k + out[-1] * (1.0 - k))
    return out


def _sample_std(vals: List[float], mean_val: Optional[float] = None) -> float:
    n = len(vals)
    if n < 2:
        return 0.0
    mu = (sum(vals) / n) if mean_val is None else mean_val
    var = sum((x - mu) * (x - mu) for x in vals) / (n - 1)
    return math.sqrt(var) if var > 0.0 else 0.0


def compute_symbol_context(symbol: str, bar_ts: Optional[int] = None) -> Dict[str, Any]:
    """
    Computes all causal 1m/5m/15m/1h/4h indicators, 16-agent features, 1m Mean-L2 depth ratios,
    and rolling 1H-6H chart S/R walls purely in RAM for XAUTUSD, BTCUSD, or ETHUSD
    with exact parity to the vectorized NumPy/Pandas backtests (<15ms on 25,000 bars).
    """
    m = HUB.markets[symbol]
    bars_full = list(m.bars_1m)
    if len(bars_full) < 30:
        return {}

    n_full = len(bars_full)
    closes_full = [float(b["close"]) for b in bars_full]
    emad = _ema_series(closes_full, 1440)[-1]
    emam = _ema_series(closes_full, 7200)[-1]

    closes_4k = closes_full[-min(4000, n_full):]
    ema9 = _ema_series(closes_4k, 9)[-1]
    ema15 = _ema_series(closes_4k, 15)[-1]
    ema50 = _ema_series(closes_4k, 60)[-1]
    ema60 = ema50
    ema200 = _ema_series(closes_4k, 240)[-1]
    ema240 = ema200

    ema12_5m = _ema_series(closes_4k, 60)
    ema26_5m = _ema_series(closes_4k, 130)
    macd_l = [a - b for a, b in zip(ema12_5m, ema26_5m)]
    macd_s = _ema_series(macd_l, 45)
    macd_h = [a - b for a, b in zip(macd_l, macd_s)]
    macd_up = (macd_h[-1] > macd_h[-4]) if len(macd_h) >= 4 else True
    macd_dn = (macd_h[-1] < macd_h[-4]) if len(macd_h) >= 4 else False

    # All non-EMA features look back <= 1500 bars (VWAP=1440, TR15=460, S/R=360)
    bars = bars_full[-min(1600, n_full):]
    n_bars = len(bars)
    opens = [float(b["open"]) for b in bars]
    highs = [float(b["high"]) for b in bars]
    lows = [float(b["low"]) for b in bars]
    closes = [float(b["close"]) for b in bars]
    raw_vols = [float(b.get("volume", 1.0)) for b in bars]

    o, h, l, c = opens[-1], highs[-1], lows[-1], closes[-1]

    d_vols = [max(rv / 1000.0, 1.0) for rv in raw_vols]
    frozen_cap = float(FROZEN_MODELS.get(symbol, {}).get("vol_cap", 0.0) or 0.0)
    if frozen_cap > 1.0:
        vol_cap = frozen_cap
    else:
        all_d_vols = [max(float(b.get("volume", 1.0)) / 1000.0, 1.0) for b in bars_full]
        sorted_v = sorted(all_d_vols)
        p985 = sorted_v[min(len(sorted_v) - 1, int(0.985 * (len(sorted_v) - 1)))]
        med_v = sorted_v[len(sorted_v) // 2]
        vol_cap = max(p985, med_v * 12.0, 1.0)
    norm_vols = [min(max(x, 1.0), vol_cap) for x in d_vols]
    v = norm_vols[-1]

    eps_body = 0.50 if symbol == "BTCUSD" else 0.05
    body = max(abs(c - o), eps_body)
    lw = max(0.0, min(o, c) - l) / body
    uw = max(0.0, h - max(o, c)) / body
    rng_bar = max(h - l, eps_body)
    lw_rng = max(0.0, min(o, c) - l) / rng_bar
    uw_rng = max(0.0, h - max(o, c)) / rng_bar
    body_ratio = abs(c - o) / max(h - l, 0.05)
    bull_disp = (c > o) and (body_ratio >= 0.55)
    bear_disp = (c < o) and (body_ratio >= 0.55)

    prev_h = highs[-2] if n_bars >= 2 else h
    prev_l = lows[-2] if n_bars >= 2 else l
    b_mss = (c > o) and (c > prev_h)
    s_mss = (c < o) and (c < prev_l)
    sh5_prev = max(highs[-min(6, n_bars):-1]) if n_bars >= 2 else h
    sl5_prev = min(lows[-min(6, n_bars):-1]) if n_bars >= 2 else l
    b_mss_5b = (c > o) and (c > sh5_prev)
    s_mss_5b = (c < o) and (c < sl5_prev)

    min_clv_rng = 1e-4 if symbol in ("BTCUSD", "ETHUSD") else 1e-6
    bar_deltas: List[float] = []
    cvd_vals: List[float] = []
    cvd_acc = 0.0
    for bo, bh, bl, bc, v_n in zip(opens, highs, lows, closes, norm_vols):
        brng = max(bh - bl, min_clv_rng)
        clv_body = (bc - bo) / brng
        clv_wick = ((min(bo, bc) - bl) - (bh - max(bo, bc))) / brng
        eff_bias = max(-1.0, min(1.0, 0.7 * clv_body + 0.3 * clv_wick))
        bd = eff_bias * v_n * 0.45
        bar_deltas.append(bd)
        cvd_acc += bd
        cvd_vals.append(cvd_acc)

    d5 = sum(bar_deltas[-5:])
    d15 = sum(bar_deltas[-15:])
    bd_win = bar_deltas[-min(30, n_bars):]
    bd_mean = sum(bd_win) / len(bd_win)
    bd_std = _sample_std(bd_win, bd_mean) + 1e-6
    delta_z = (bar_deltas[-1] - bd_mean) / bd_std

    # 30-bar vol_z (F["vol_z"]) AND 60-bar vz (A["vz"] = precompute_features vol_z_score)
    vol_win30 = norm_vols[-min(30, n_bars):]
    mean_v30 = sum(vol_win30) / len(vol_win30)
    std_v30 = _sample_std(vol_win30, mean_v30) + 1e-6
    vol_z_30 = (v - mean_v30) / std_v30

    vol_win60 = norm_vols[-min(60, n_bars):]
    mean_v = sum(vol_win60) / len(vol_win60)
    std_v_raw = _sample_std(vol_win60, mean_v)
    std_v = 1.0 if std_v_raw == 0.0 else std_v_raw
    vz = (v - mean_v) / std_v

    h_src = highs[:-1] if n_bars >= 5 else highs
    l_src = lows[:-1] if n_bars >= 5 else lows

    sh15 = max(h_src[-min(15, len(h_src)):])
    sl15 = min(l_src[-min(15, len(l_src)):])
    sh20 = max(h_src[-min(20, len(h_src)):])
    sl20 = min(l_src[-min(20, len(l_src)):])
    sh30 = max(h_src[-min(30, len(h_src)):])
    sl30 = min(l_src[-min(30, len(l_src)):])
    min_l_7 = min(lows[-min(7, n_bars):])
    max_h_7 = max(highs[-min(7, n_bars):])
    min_l_5 = min(lows[-min(5, n_bars):])
    max_h_5 = max(highs[-min(5, n_bars):])
    rh60 = max(h_src[-min(60, len(h_src)):])
    rl60 = min(l_src[-min(60, len(h_src)):])
    min_box60 = 10.0 if symbol == "BTCUSD" else 1.0
    rng_60 = max(rh60 - rl60, 0.10)
    rng_60_f = max(rh60 - rl60, min_box60)
    poc60_slice = sorted(closes[-min(61, n_bars):-1] if n_bars >= 5 else closes)
    poc60 = poc60_slice[len(poc60_slice) // 2]
    rpos60 = max(0.0, min(1.0, (c - rl60) / rng_60_f))
    fib60_l = (rh60 - l) / rng_60
    fib60_s = (h - rl60) / rng_60
    room_h60 = max(0.10, rh60 - c)
    room_l60 = max(0.10, c - rl60)

    rh120 = max(h_src[-min(120, len(h_src)):])
    rl120 = min(l_src[-min(120, len(l_src)):])
    rh240 = max(h_src[-min(240, len(h_src)):])
    rl240 = min(l_src[-min(240, len(l_src)):])
    rng_240 = max(rh240 - rl240, 0.10)
    rng_240_f = max(rh240 - rl240, min_box60)
    bpos240 = max(0.0, min(1.0, (c - rl240) / rng_240_f))
    fib240_l = (rh240 - l) / rng_240
    fib240_s = (h - rl240) / rng_240
    room_h240 = max(0.10, rh240 - c)
    room_l240 = max(0.10, c - rl240)

    rh360 = max(h_src[-min(360, len(h_src)):])
    rl360 = min(l_src[-min(360, len(l_src)):])
    swing_10_low = min(lows[-min(10, n_bars):])
    swing_10_high = max(highs[-min(10, n_bars):])
    swing_12_low = min(lows[-min(12, n_bars):])
    swing_12_high = max(highs[-min(12, n_bars):])
    swing_20_low = min(lows[-min(20, n_bars):])
    swing_20_high = max(highs[-min(20, n_bars):])

    # Tail-only ATR/TR15/CHOP/ADX computation (exact match to 210+210 window, <2ms on 8,500 bars)
    tail_tr_start = max(0, n_bars - 300)
    tr1_tail = []
    for i in range(tail_tr_start, n_bars):
        if i == 0:
            tr1_tail.append(highs[0] - lows[0])
        else:
            tr1_tail.append(max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1])))
    atr_1m = sum(tr1_tail[-min(14, len(tr1_tail)):]) / min(14, len(tr1_tail))
    atr_15m_f = (sum(tr1_tail[-min(60, len(tr1_tail)):]) / min(60, len(tr1_tail))) * 2.2

    tail15_start = max(0, n_bars - 460)
    tr15_tail: List[float] = []
    pdm_tail: List[float] = []
    mdm_tail: List[float] = []
    for i in range(tail15_start, n_bars):
        i0 = max(0, i - 14)
        h15_i = max(highs[i0:i + 1])
        l15_i = min(lows[i0:i + 1])
        c15_p = closes[max(0, i - 15)]
        tr15_tail.append(max(h15_i - l15_i, abs(h15_i - c15_p), abs(l15_i - c15_p)))
        up_m = highs[i] - highs[max(0, i - 15)]
        dn_m = -(lows[i] - lows[max(0, i - 15)])
        pdm_tail.append(up_m if (up_m > dn_m and up_m > 0) else 0.0)
        mdm_tail.append(dn_m if (dn_m > up_m and dn_m > 0) else 0.0)

    n_t15 = len(tr15_tail)
    w_210 = min(210, n_t15)
    raw_atr_15m = sum(tr15_tail[-w_210:]) / w_210
    atr_5m = raw_atr_15m

    # Rolling 240-bar mean of 60-bar range (exact BTC F["atr_60m"])
    rng60_start = max(0, n_bars - 240)
    rng60_list = [max(highs[max(0, i - 59):i + 1]) - min(lows[max(0, i - 59):i + 1]) for i in range(rng60_start, n_bars)]
    atr_60m = (sum(rng60_list) / len(rng60_list)) if rng60_list else (raw_atr_15m * 1.85)

    tr15_sum = sum(tr15_tail[-1 - 15 * k] for k in range(14) if (n_t15 - 1 - 15 * k) >= 0)
    hl_range_210 = max(max(highs[-min(210, n_bars):]) - min(lows[-min(210, n_bars):]), 0.10)
    chop = 100.0 * math.log10(max(tr15_sum / hl_range_210, 1.0)) / math.log10(14.0) if n_bars >= 210 else 48.0

    # Exact ADX(14) on 15M = 210-bar rolling mean of DX (matches precompute_features L116-120)
    dx_vals: List[float] = []
    if n_t15 >= 30:
        for k_end in range(max(30, n_t15 - 209), n_t15 + 1):
            k_beg = max(0, k_end - 210)
            w_k = k_end - k_beg
            atr_k = sum(tr15_tail[k_beg:k_end]) / w_k
            atr_k = 0.10 if atr_k == 0.0 else atr_k
            pdi_k = 100.0 * (sum(pdm_tail[k_beg:k_end]) / w_k) / atr_k
            mdi_k = 100.0 * (sum(mdm_tail[k_beg:k_end]) / w_k) / atr_k
            denom_k = pdi_k + mdi_k
            denom_k = 1.0 if denom_k == 0.0 else denom_k
            dx_vals.append(100.0 * abs(pdi_k - mdi_k) / denom_k)
    adx = (sum(dx_vals) / len(dx_vals)) if dx_vals else 20.0

    p_60 = sum(abs(closes[i] - closes[i - 1]) for i in range(max(1, n_bars - 60), n_bars))
    ker_1h = abs(c - closes[-min(61, n_bars)]) / (p_60 + 1e-6) if n_bars >= 10 else 0.35
    p_15 = sum(abs(closes[i] - closes[i - 1]) for i in range(max(1, n_bars - 15), n_bars))
    ker_15m = abs(c - closes[-min(16, n_bars)]) / (p_15 + 1e-6) if n_bars >= 8 else 0.35
    p_10 = sum(abs(closes[i] - closes[i - 1]) for i in range(max(1, n_bars - 10), n_bars))
    ker_1m = abs(c - closes[-min(11, n_bars)]) / (p_10 + 1e-6) if n_bars >= 5 else 0.35
    min_atr_ter = 5.0 if symbol == "BTCUSD" else 0.25
    ter_ratio = max(rh60 - rl60, min_box60) / max(atr_1m, min_atr_ter)

    g5, l5 = [], []
    for i in range(max(5, n_bars - 70), n_bars):
        df5 = closes[i] - closes[i - 5]
        g5.append(max(df5, 0.0))
        l5.append(max(-df5, 0.0))
    rsi5 = (100.0 - 100.0 / (1.0 + (sum(g5) / len(g5)) / max(sum(l5) / len(l5), 0.01))) if g5 else 50.0

    g14, l14 = [], []
    for i in range(max(1, n_bars - 14), n_bars):
        df1 = closes[i] - closes[i - 1]
        g14.append(max(df1, 0.0))
        l14.append(max(-df1, 0.0))
    rsi14 = (100.0 - 100.0 / (1.0 + (sum(g14) / len(g14)) / max(sum(l14) / len(l14), 1e-6))) if g14 else 50.0

    roc_5m = c - closes[-min(6, n_bars)]
    roc_15m = c - closes[-min(16, n_bars)]
    cvd_min_15 = min(cvd_vals[-min(16, n_bars):-1]) if n_bars >= 2 else cvd_vals[-1]
    cvd_max_15 = max(cvd_vals[-min(16, n_bars):-1]) if n_bars >= 2 else cvd_vals[-1]
    cvd_tol15 = 0.30 if symbol == "XAUTUSD" else (0.35 * atr_1m)
    cvd_div_bull = (l <= sl15 + cvd_tol15) and (cvd_vals[-1] > cvd_min_15)
    cvd_div_bear = (h >= sh15 - cvd_tol15) and (cvd_vals[-1] < cvd_max_15)

    cvd_min_20 = min(cvd_vals[-min(21, n_bars):-1]) if n_bars >= 2 else cvd_vals[-1]
    cvd_max_20 = max(cvd_vals[-min(21, n_bars):-1]) if n_bars >= 2 else cvd_vals[-1]
    cvd_tol20 = 0.35 * atr_1m
    cvd_div_20_bull = (l <= sl20 + cvd_tol20) and (cvd_vals[-1] > cvd_min_20)
    cvd_div_20_bear = (h >= sh20 - cvd_tol20) and (cvd_vals[-1] < cvd_max_20)

    sh_8 = max(h_src[-min(8, len(h_src)):])
    sl_8 = min(l_src[-min(8, len(l_src)):])
    bos_bull = (c > sh_8) and (c > o)
    bos_bear = (c < sl_8) and (c < o)
    gate_fvg_tol = 0.60 if symbol == "XAUTUSD" else (0.50 * atr_1m)
    fvg_bull_gate = (n_bars >= 4) and (l <= highs[-4] + gate_fvg_tol) and (c > o) and (c >= ema15)
    fvg_bear_gate = (n_bars >= 4) and (h >= lows[-4] - gate_fvg_tol) and (c < o) and (c <= ema15)

    win_fvg_tol = 10.0 if symbol == "BTCUSD" else 0.30
    bull_fvg_win = False
    bear_fvg_win = False
    stop_b_win = False
    stop_s_win = False
    u_grab_win = False
    l_grab_win = False
    b_abs_win = False
    s_abs_win = False

    for j in range(max(2, n_bars - 10), n_bars):
        bo_j, bh_j, bl_j, bc_j = opens[j], highs[j], lows[j], closes[j]
        body_j = max(abs(bc_j - bo_j), eps_body)
        lw_j = max(0.0, min(bo_j, bc_j) - bl_j) / body_j
        uw_j = max(0.0, bh_j - max(bo_j, bc_j)) / body_j
        vw_j = norm_vols[max(0, j - 59):j + 1]
        mw_j = sum(vw_j) / len(vw_j)
        sw_j = _sample_std(vw_j, mw_j)
        vz_j = (norm_vols[j] - mw_j) / (1.0 if sw_j == 0.0 else sw_j)
        d5_j = sum(bar_deltas[max(0, j - 4):j + 1])
        if (bl_j - highs[j - 2]) >= win_fvg_tol:
            bull_fvg_win = True
        if (lows[j - 2] - bh_j) >= win_fvg_tol:
            bear_fvg_win = True
        if vz_j >= 1.3 and lw_j >= 1.3:
            stop_b_win = True
        if vz_j >= 1.3 and uw_j >= 1.3:
            stop_s_win = True
        rh60_j = max(highs[max(0, j - 60):j]) if j > 0 else highs[0]
        rl60_j = min(lows[max(0, j - 60):j]) if j > 0 else lows[0]
        rh60_j1 = max(highs[max(0, j - 61):max(1, j - 1)]) if j > 1 else highs[0]
        rl60_j1 = min(lows[max(0, j - 61):max(1, j - 1)]) if j > 1 else lows[0]
        if (bh_j >= rh60_j) or (highs[j - 1] >= rh60_j1):
            u_grab_win = True
        if (bl_j <= rl60_j) or (lows[j - 1] <= rl60_j1):
            l_grab_win = True
        if j >= n_bars - 8:
            if d5_j < 0 and (bc_j > bo_j or lw_j >= 1.5):
                b_abs_win = True
            if d5_j > 0 and (bc_j < bo_j or uw_j >= 1.5):
                s_abs_win = True

    ts_val = int(bar_ts if bar_ts is not None else bars[-1].get("time", time.time()))
    brng_last = max(h - l, min_clv_rng)
    eff_bias_last = max(
        -1.0,
        min(1.0, 0.7 * ((c - o) / brng_last) + 0.3 * (((min(o, c) - l) - (h - max(o, c))) / brng_last)),
    )
    ratio_native_last = max(0.45, min(2.2, 1.0 + 0.65 * eff_bias_last))

    # 1m Mean-L2 Entry Resolution (eliminates single-second :02s L2 flicker while keeping 100% replay parity)
    b_l2 = m.bar_l2_map.get(ts_val)
    if b_l2 is None and m.cur_l2_samples and m.l2_depth.get("bids"):
        n_s = len(m.cur_l2_samples)
        r5_m = sum(x[0] for x in m.cur_l2_samples) / n_s
        r10_m = sum(x[1] for x in m.cur_l2_samples) / n_s
        b_l2 = {
            "ratio": r5_m,
            "ratio_10": r10_m,
            "l2_max": max(max(x[0], x[1], 1.0 / max(x[0], 0.1), 1.0 / max(x[1], 0.1)) for x in m.cur_l2_samples),
            "imbalance": sum(x[2] for x in m.cur_l2_samples) / n_s,
            "spread": sum(x[3] for x in m.cur_l2_samples) / n_s,
            "from_live_1s": True,
        }

    from_live_1s = False
    if b_l2 is not None:
        raw_r5 = float(b_l2.get("ratio", 1.0))
        if b_l2.get("from_live_1s"):
            # Exact 50% DOM snapshot + 50% native CLV ratio/imbalance calibration across all 3 assets
            # (matches _extend_gold_df L168 and prepare_delta_eth_oct8_l2_data.py L387)
            from_live_1s = True
            dom_clamped = max(0.25, min(4.0, raw_r5))
            l2_ratio = round(0.5 * dom_clamped + 0.5 * ratio_native_last, 4)
            l2_max = round(max(1.1, abs(l2_ratio) * 1.15), 3)
            db_imb = round(0.5 * float(b_l2.get("imbalance", 0.0)) + 0.5 * (eff_bias_last * 0.45), 4)
        else:
            l2_ratio = round(raw_r5, 4)
            l2_max = round(float(b_l2.get("l2_max", max(1.1, abs(l2_ratio) * 1.15))), 3)
            db_imb = round(float(b_l2.get("imbalance", 0.0)), 4)
        spread = round(float(b_l2.get("spread", PAIR_SPECS[symbol]["default_spread"])), 3)
        l2_ts_val = float(ts_val)
    elif m.l2_depth.get("bids"):
        raw_r5 = float(m.l2_depth.get("ratio", 1.0))
        from_live_1s = True
        dom_clamped = max(0.25, min(4.0, raw_r5))
        l2_ratio = round(0.5 * dom_clamped + 0.5 * ratio_native_last, 4)
        l2_max = round(max(1.1, abs(l2_ratio) * 1.15), 3)
        db_imb = round(0.5 * float(m.l2_depth.get("imbalance", 0.0)) + 0.5 * (eff_bias_last * 0.45), 4)
        spread = float(m.l2_depth.get("spread", PAIR_SPECS[symbol]["default_spread"]))
        l2_ts_val = float(m.l2_depth.get("timestamp", 0.0))
    else:
        l2_ratio = float(m.l2_depth.get("ratio", 1.0))
        l2_max = float(m.l2_depth.get("l2_max", max(1.1, abs(l2_ratio) * 1.15)))
        db_imb = float(m.l2_depth.get("imbalance", 0.0))
        spread = float(m.l2_depth.get("spread", PAIR_SPECS[symbol]["default_spread"]))
        l2_ts_val = float(m.l2_depth.get("timestamp", 0.0))
    eq_tol = 40.0 if symbol == "BTCUSD" else 1.20
    htf_tol = 85.0 if symbol == "BTCUSD" else 2.50
    near_eqh_60 = sum(1.0 for x in highs[-min(61, n_bars):-1] if abs(rh60 - x) <= eq_tol)
    near_eql_60 = sum(1.0 for x in lows[-min(61, n_bars):-1] if abs(x - rl60) <= eq_tol)
    vol_cluster = min(4.0, max(0.0, vz))
    l2_ask_wall = min(2.0, max(0.5, 2.0 - l2_ratio)) * 18.0
    l2_bid_wall = min(2.0, max(0.5, l2_ratio)) * 18.0
    htf_align_hi = 16.0 if abs(rh240 - rh60) <= htf_tol else 6.0
    htf_align_lo = 16.0 if abs(rl60 - rl240) <= htf_tol else 6.0
    u_liq = max(10.0, min(99.0, 15.0 + near_eqh_60 * 6.5 + vol_cluster * 7.5 + l2_ask_wall + htf_align_hi))
    l_liq = max(10.0, min(99.0, 15.0 + near_eql_60 * 6.5 + vol_cluster * 7.5 + l2_bid_wall + htf_align_lo))

    if symbol == "XAUTUSD":
        l2_abs_bull = (lw_rng >= 0.30 and l2_ratio >= 1.04) or (l2_ratio >= 1.16)
        l2_abs_bear = (uw_rng >= 0.30 and l2_ratio <= 0.96) or (l2_ratio <= 0.86)
    else:
        l2_abs_bull = (lw_rng >= 0.28 and l2_ratio >= 1.03) or (l2_ratio >= 1.15) or (db_imb >= 0.08)
        l2_abs_bear = (uw_rng >= 0.28 and l2_ratio <= 0.97) or (l2_ratio <= 0.87) or (db_imb <= -0.08)

    # Exact Session-Reset Cumulative VWAP (22:00 UTC Gold COMEX rollover, 00:00 UTC Crypto)
    vwap_reset_hr = 22 if symbol == "XAUTUSD" else 0
    vwap_start = max(0, n_bars - 1440)
    for i in range(n_bars - 1, max(0, n_bars - 1500), -1):
        b_t = int(bars[i].get("time", 0))
        if b_t > 0:
            hr_i = datetime.fromtimestamp(b_t, tz=timezone.utc).hour
            if i > 0:
                b_tp = int(bars[i - 1].get("time", 0))
                hr_p = datetime.fromtimestamp(b_tp, tz=timezone.utc).hour if b_tp > 0 else hr_i
                if hr_i == vwap_reset_hr and hr_p != vwap_reset_hr:
                    vwap_start = i
                    break
            elif hr_i == vwap_reset_hr:
                vwap_start = 0
                break
    tpv_sum = sum(((highs[i] + lows[i] + closes[i]) / 3.0) * norm_vols[i] for i in range(vwap_start, n_bars))
    v_sum_vw = sum(norm_vols[vwap_start:]) + 1e-6
    vwap = tpv_sum / v_sum_vw
    c60 = closes[-min(60, n_bars):]
    vwap_std = _sample_std(c60) + 1e-6
    vwap_z = max(-4.0, min(4.0, (c - vwap) / vwap_std))

    dt_utc = datetime.fromtimestamp(ts_val, tz=timezone.utc)
    utc_hr = dt_utc.hour
    est_hr = (utc_hr - 5) % 24
    mins = dt_utc.minute
    dow = dt_utc.weekday()

    news_mult = 3.2 if symbol == "XAUTUSD" else 3.5
    news_lock = ((est_hr == 8) and (25 <= mins <= 36) and ((h - l) >= news_mult * atr_1m)) or ((h - l) >= 5.5 * atr_1m)
    in_session = est_hr in (2, 3, 4, 5, 7, 8, 10, 11, 12, 15, 16, 17, 23)
    kz_win = est_hr in (2, 3, 4, 5, 7, 8, 10, 11, 12)
    sb_win = (est_hr in (3, 10, 15)) or (mins >= 50) or (mins <= 10)
    sess = "LONDON" if (2 <= est_hr <= 7) else ("NEW_YORK" if (8 <= est_hr <= 12) else "ASIA")

    if symbol == "XAUTUSD":
        david_vec = [
            ker_1h,
            ker_15m,
            ker_1m,
            min(2.0, max(0.0, ter_ratio / 15.0)),
            rpos60,
            bpos240,
            vwap_z / 3.0,
            min(3.0, max(-2.0, vol_z_30 / 3.0)),
            min(3.0, max(-2.0, delta_z / 3.0)),
            min(1.0, max(-1.0, l2_ratio - 1.0)),
        ]
    else:
        atr_pct = (atr_1m / max(c, 1.0)) * 100.0
        david_vec = [
            ker_1h,
            ker_15m,
            rpos60,
            bpos240,
            vol_z_30,
            delta_z,
            l2_ratio,
            rsi14,
            roc_15m,
            atr_pct,
        ]

    # Strictly causal closed-15m resampled EMA50, EMA200 & Wilder ADX(14) for 24H_BTC_TREND_PB_KZ parity
    cur_15m_bucket = (ts_val // 900) * 900
    b15_src = bars_full[-min(9600, n_full):]
    b15_h: List[float] = []
    b15_l: List[float] = []
    b15_c: List[float] = []
    prev_b15 = -1
    for b_item in b15_src:
        bt = int(b_item.get("time", 0))
        bk = (bt // 900) * 900
        if bk >= cur_15m_bucket:
            break
        bh_v, bl_v, bc_v = float(b_item["high"]), float(b_item["low"]), float(b_item["close"])
        if bk != prev_b15:
            prev_b15 = bk
            b15_h.append(bh_v)
            b15_l.append(bl_v)
            b15_c.append(bc_v)
        else:
            b15_h[-1] = max(b15_h[-1], bh_v)
            b15_l[-1] = min(b15_l[-1], bl_v)
            b15_c[-1] = bc_v

    if len(b15_c) >= 20:
        ema50_15m = _ema_series(b15_c, 50)[-1]
        ema200_15m = _ema_series(b15_c, 200)[-1]
        al14 = 1.0 / 14.0
        atr15_w = b15_h[0] - b15_l[0]
        pdm15_w = 0.0
        ndm15_w = 0.0
        adx15_ewm = 20.0
        for idx15 in range(1, len(b15_c)):
            tr_i = max(b15_h[idx15] - b15_l[idx15], abs(b15_h[idx15] - b15_c[idx15 - 1]), abs(b15_l[idx15] - b15_c[idx15 - 1]))
            up_i = b15_h[idx15] - b15_h[idx15 - 1]
            dn_i = b15_l[idx15 - 1] - b15_l[idx15]
            p_i = up_i if (up_i > dn_i and up_i > 0.0) else 0.0
            n_i = dn_i if (dn_i > up_i and dn_i > 0.0) else 0.0
            atr15_w = al14 * tr_i + (1.0 - al14) * atr15_w
            pdm15_w = al14 * p_i + (1.0 - al14) * pdm15_w
            ndm15_w = al14 * n_i + (1.0 - al14) * ndm15_w
            if atr15_w > 1e-9:
                pdi_i = 100.0 * pdm15_w / atr15_w
                ndi_i = 100.0 * ndm15_w / atr15_w
                den_i = pdi_i + ndi_i
                dx_i = (100.0 * abs(pdi_i - ndi_i) / den_i) if den_i > 1e-9 else 0.0
                adx15_ewm = dx_i if idx15 == 1 else (al14 * dx_i + (1.0 - al14) * adx15_ewm)
    else:
        ema50_15m = ema50
        ema200_15m = ema200
        adx15_ewm = adx

    ctx = {
        "symbol": symbol,
        "ema50_15m": ema50_15m, "ema200_15m": ema200_15m, "adx15_ewm": adx15_ewm,
        "o": o, "h": h, "l": l, "c": c, "v": v,
        "ema9": ema9, "ema15": ema15, "ema50": ema50, "ema60": ema60,
        "ema200": ema200, "ema240": ema240, "emad": emad, "emam": emam,
        "macd_up": macd_up, "macd_dn": macd_dn,
        "lw": lw, "uw": uw, "lw_rng": lw_rng, "uw_rng": uw_rng,
        "bull_disp": bull_disp, "bear_disp": bear_disp,
        "b_mss": b_mss, "s_mss": s_mss, "b_mss_5b": b_mss_5b, "s_mss_5b": s_mss_5b,
        "d5": d5, "d15": d15, "delta_z": delta_z, "vz": vz, "vol_z_30": vol_z_30,
        "atr_1m": atr_1m, "atr_5m": atr_5m, "atr_15m": atr_15m_f, "atr_60m": atr_60m,
        "chop": chop, "adx": adx,
        "ker_1h": ker_1h, "ker_15m": ker_15m, "ker_1m": ker_1m, "ter_ratio": ter_ratio,
        "rsi5": rsi5, "rsi14": rsi14, "roc_5m": roc_5m, "roc_15m": roc_15m,
        "cvd_div_bull": cvd_div_bull, "cvd_div_bear": cvd_div_bear,
        "cvd_div_20_bull": cvd_div_20_bull, "cvd_div_20_bear": cvd_div_20_bear,
        "bos_bull": bos_bull, "bos_bear": bos_bear,
        "fvg_bull_gate": fvg_bull_gate, "fvg_bear_gate": fvg_bear_gate,
        "bull_fvg": bull_fvg_win, "bear_fvg": bear_fvg_win,
        "stop_b": stop_b_win, "stop_s": stop_s_win,
        "u_grab": u_grab_win, "l_grab": l_grab_win,
        "b_abs": b_abs_win, "s_abs": s_abs_win,
        "u_liq": u_liq, "l_liq": l_liq,
        "l2_ratio": l2_ratio, "l2_max": l2_max, "db_imb": db_imb, "spread": spread, "l2_ts": l2_ts_val,
        "from_live_1s": from_live_1s,
        "l2_abs_bull": l2_abs_bull, "l2_abs_bear": l2_abs_bear, "vwap_z": vwap_z,
        "sh15": sh15, "sl15": sl15,
        "sh20": sh20, "sl20": sl20,
        "sh30": sh30, "sl30": sl30,
        "min_l_7": min_l_7, "max_h_7": max_h_7,
        "min_l_5": min_l_5, "max_h_5": max_h_5,
        "rh60": rh60, "rl60": rl60, "box_w60": rh60 - rl60, "poc60": poc60, "rpos60": rpos60,
        "fib60_l": fib60_l, "fib60_s": fib60_s, "room_h60": room_h60, "room_l60": room_l60,
        "rh120": rh120, "rl120": rl120,
        "rh240": rh240, "rl240": rl240, "bpos240": bpos240,
        "fib240_l": fib240_l, "fib240_s": fib240_s, "room_h240": room_h240, "room_l240": room_l240,
        "rh360": rh360, "rl360": rl360,
        "swing_10_low": swing_10_low, "swing_10_high": swing_10_high,
        "swing_12_low": swing_12_low, "swing_12_high": swing_12_high,
        "swing_20_low": swing_20_low, "swing_20_high": swing_20_high,
        "bar_ts": ts_val,
        "allow_1m": bool(HUB.pair_allow_1m.get(symbol, True)),
        "specialist_cd_until": dict(m.specialist_cd_until),
        "utc_hr": utc_hr, "est_hr": est_hr, "mins": mins, "dow": dow, "sess": sess,
        "news_lock": news_lock, "in_session": in_session, "kz_win": kz_win, "sb_win": sb_win,
        "david_vec": david_vec,
    }
    m.last_ctx = ctx
    return ctx


def compute_sr_targets(entry_px: float, ref_dist: float, direction: str, ctx: Dict[str, Any], max_wall_r: float = 3.80) -> Dict[str, Any]:
    if ref_dist <= 0:
        ref_dist = 1.0
    if direction == "LONG":
        sr1h = (ctx["rh60"] - entry_px) / ref_dist
        sr2h = (ctx["rh120"] - entry_px) / ref_dist
        sr4h = (ctx["rh240"] - entry_px) / ref_dist
        sr6h = (ctx["rh360"] - entry_px) / ref_dist
    else:
        sr1h = (entry_px - ctx["rl60"]) / ref_dist
        sr2h = (entry_px - ctx["rl120"]) / ref_dist
        sr4h = (entry_px - ctx["rl240"]) / ref_dist
        sr6h = (entry_px - ctx["rl360"]) / ref_dist

    sr_walls = sorted(list({round(w, 2) for w in (sr1h, sr2h, sr4h, sr6h) if 1.15 <= w <= max_wall_r}))
    outer_tp_r = 3.50
    for w in reversed(sr_walls):
        if 2.60 <= w <= 3.65:
            outer_tp_r = round(w * 0.98, 2)
            break
    tp_price = round(entry_px + outer_tp_r * ref_dist if direction == "LONG" else entry_px - outer_tp_r * ref_dist, 2)
    return {
        "sr1h": round(sr1h, 2),
        "sr_walls": sr_walls,
        "outer_tp_r": outer_tp_r,
        "tp_price": tp_price,
    }


# ==============================================================================
# 1. GOLD (XAUTUSD) — MERGE_1_VPS_EXACT_MASTER (Mon-Fri MERGE_3 + 5m Judas + 0.60x SL)
# ==============================================================================
def _eval_gold_16_agents(side: str, initiator: str, tf: str, ctx: Dict[str, Any]) -> Tuple[bool, List[str]]:
    """Evaluate all 16 Syndicate Floor Agents on a Gold candidate bar using 30-bar vol_z."""
    c, o, h, l = ctx["c"], ctx["o"], ctx["h"], ctx["l"]
    ema15, ema50, ema200 = ctx["ema15"], ctx["ema50"], ctx["ema200"]
    ker_1h, ter, bpos60 = ctx["ker_1h"], ctx["ter_ratio"], ctx["rpos60"]
    l2_5, l2_max = ctx["l2_ratio"], ctx["l2_max"]
    vol_z, delta_z = ctx["vol_z_30"], ctx["delta_z"]
    lw_rng, uw_rng = ctx["lw_rng"], ctx["uw_rng"]
    vwap_z, rsi = ctx["vwap_z"], ctx["rsi14"]
    est_hr = ctx["est_hr"]

    hard_vetoes = []
    confirming = [initiator]
    dom_vol, dom_l2 = False, False

    if ker_1h < 0.14 and ter < 3.5 and tf == "1m":
        hard_vetoes.append("1:MARCUS")
    elif (side == "BUY" and c >= ema50) or (side == "SELL" and c <= ema50) or ker_1h >= 0.24:
        confirming.append("1:MARCUS")

    if side == "BUY" and bpos60 > 0.96 and ker_1h < 0.22 and initiator != "8:MAX":
        hard_vetoes.append("2:ARTHUR")
    elif side == "SELL" and bpos60 < 0.04 and ker_1h < 0.22 and initiator != "8:MAX":
        hard_vetoes.append("2:ARTHUR")
    elif (side == "BUY" and (bpos60 <= 0.84 or c > ema200)) or (side == "SELL" and (bpos60 >= 0.16 or c < ema200)):
        confirming.append("2:ARTHUR")

    if ctx["news_lock"]:
        hard_vetoes.append("3:BEN")

    if (side == "BUY" and (ctx["roc_15m"] >= -3.0 or ctx["cvd_div_bull"])) or (side == "SELL" and (ctx["roc_15m"] <= 3.0 or ctx["cvd_div_bear"])):
        confirming.append("4:OWEN")

    opposing = False
    if side == "BUY":
        if ctx["bos_bull"] or ctx["fvg_bull_gate"] or c >= ema15:
            confirming.append("6:KAI")
        if bpos60 <= 0.52 or lw_rng >= 0.18:
            confirming.append("5:LEO")
        if vwap_z <= 1.95:
            confirming.append("9:ELENA")
        if c < ctx["rl60"] - 3.5 and delta_z < -2.8 and initiator != "5:LEO":
            opposing = True
    else:
        if ctx["bos_bear"] or ctx["fvg_bear_gate"] or c <= ema15:
            confirming.append("6:KAI")
        if bpos60 >= 0.48 or uw_rng >= 0.18:
            confirming.append("5:LEO")
        if vwap_z >= -1.95:
            confirming.append("9:ELENA")
        if c > ctx["rh60"] + 3.5 and delta_z > 2.8 and initiator != "5:LEO":
            opposing = True

    in_kz = not (13 <= est_hr <= 16)
    if in_kz:
        confirming.append("10:ZOE")
    else:
        hard_vetoes.append("10:ZOE")

    if ctx["spread"] > 0.65:
        hard_vetoes.append("11:SAM")
    elif side == "BUY" and l2_5 < 0.45 and lw_rng < 0.25:
        hard_vetoes.append("11:SAM")
    elif side == "SELL" and l2_5 > 1.85 and uw_rng < 0.25:
        hard_vetoes.append("11:SAM")
    else:
        if side == "BUY" and (l2_5 >= 0.72 or ctx["l2_abs_bull"] or l2_max >= 1.08 or lw_rng >= 0.16):
            dom_l2 = True
            confirming.append("11:SAM")
        elif side == "SELL" and (l2_5 <= 1.28 or ctx["l2_abs_bear"] or l2_max >= 1.08 or uw_rng >= 0.16):
            dom_l2 = True
            confirming.append("11:SAM")

    if vol_z < -1.65:
        hard_vetoes.append("12:JACK")
    else:
        if side == "BUY" and (lw_rng >= 0.16 or delta_z >= -0.95 or vol_z >= -0.65 or c >= o):
            dom_vol = True
            confirming.append("12:JACK")
        elif side == "SELL" and (uw_rng >= 0.16 or delta_z <= 0.95 or vol_z >= -0.65 or c <= o):
            dom_vol = True
            confirming.append("12:JACK")

    if (side == "BUY" and rsi >= 85.0) or (side == "SELL" and rsi <= 15.0):
        hard_vetoes.append("13:CLARA")
    else:
        confirming.append("13:CLARA")

    passed = (not hard_vetoes) and (not opposing) and in_kz and dom_vol and dom_l2
    return passed, sorted(list(set(confirming)))


def evaluate_gold_signal(ctx: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Evaluates XAUTUSD MASTER_24H_ASIA_NY_PEAK (100% A-to-Z Backtest Parity):
    - Priority 1 (FLOOR_16AG): 16-Agent / 11-Specialist / 6-Pod Floor (dsa_pf >= 1.05, DAVID >= 48%, Chop <= 65, CME hours)
    - Priority 2 (JUDAS_4H): 5m 4H Discount/Premium Judas Liquidity Sweep (Parabolic Shield: block ADX>=48 & Chop<=30, CME hours)
    - Priority 3 (24H_L2_PATTERN): Asia + NY Peak 24H_TREND_PB_L2 & 24H_2H_SWEEP_L2OF (London 07-12 UTC Muted)
    - Exact 0.68x ATR SL [3.20-7.00] (0.80x on init_risk_pts) + 1.0x Exit Breathing Scale + 0.85R -> +0.45R Breakeven
    """
    est_hr, utc_hr, mins, dow = ctx["est_hr"], ctx["utc_hr"], ctx["mins"], ctx["dow"]
    hm_utc = utc_hr * 60 + mins
    if dow == 5 or (dow == 6 and utc_hr < 22) or (dow == 4 and hm_utc >= (20 * 60 + 55)):
        return None
    cme_ok = cme_gold_entry_ok(dow, hm_utc)

    c, o, h, l = ctx["c"], ctx["o"], ctx["h"], ctx["l"]
    ema9, ema15, ema50, ema200 = ctx["ema9"], ctx["ema15"], ctx["ema50"], ctx["ema200"]
    emad, emam = ctx["emad"], ctx["emam"]
    rsi5, vz, lw, uw = ctx["rsi5"], ctx["vz"], ctx["lw"], ctx["uw"]
    b_mss, s_mss = ctx["b_mss"], ctx["s_mss"]
    bull_disp, bear_disp = ctx["bull_disp"], ctx["bear_disp"]
    fib60_l, fib60_s = ctx["fib60_l"], ctx["fib60_s"]
    fib240_l, fib240_s = ctx["fib240_l"], ctx["fib240_s"]
    chop, adx, d5, d15 = ctx["chop"], ctx["adx"], ctx["d5"], ctx["d15"]
    poc60, rpos60, bpos240 = ctx["poc60"], ctx["rpos60"], ctx["bpos240"]
    sh20, sl20 = ctx["sh20"], ctx["sl20"]
    macd_up, macd_dn = ctx["macd_up"], ctx["macd_dn"]
    bull_fvg, bear_fvg = ctx["bull_fvg"], ctx["bear_fvg"]
    u_liq, l_liq = ctx["u_liq"], ctx["l_liq"]
    u_grab, l_grab = ctx["u_grab"], ctx["l_grab"]
    b_abs, s_abs = ctx["b_abs"], ctx["s_abs"]
    stop_b, stop_s = ctx["stop_b"], ctx["stop_s"]
    sb_win, kz_win = ctx["sb_win"], ctx["kz_win"]
    is_5m = (mins % 5) == 0
    is_15m = (mins % 15) == 0
    is_1h = (mins == 0)

    candidates: List[Dict[str, Any]] = []
    david_cache: Dict[str, Tuple[float, float]] = {}
    if dow < 5 and cme_ok:
        prime_hrs = est_hr in (2, 3, 4, 5, 8, 10, 11, 12, 18, 20, 21)
        base_gate = (not ctx["news_lock"]) and prime_hrs and (ctx["spread"] <= 0.65)
        rk_base = max(3.8, min(11.0, 1.25 * ctx["atr_5m"]))
        rm_l = (ctx["room_h240"] >= 1.10 * rk_base) or (ctx["room_h60"] >= 1.00 * rk_base)
        rm_s = (ctx["room_l240"] >= 1.10 * rk_base) or (ctx["room_l60"] >= 1.00 * rk_base)
        is_london = (ctx["sess"] == "LONDON")

        htf_bull = (
            ((c > emam) and (ema200 > emad))
            or ((c > emad) and (ema50 > ema200) and (chop < 52.5))
            or ((c > ema200) and (ema15 > ema50) and (chop < 50.0) and (d5 > 0))
        )
        htf_bear = (
            ((c < emam) and (ema50 < ema200))
            or ((c < emad) and (ema50 < ema200) and (chop < 53.5))
            or ((c < ema200) and (ema15 < ema50) and (chop < 51.0) and (d5 < 0))
        )
        sarah_l = (not is_london) and (chop < 53.5) and (35 <= rsi5 <= 66) and rm_l
        sarah_s = (32 <= rsi5 <= 66) and rm_s
        disc_l = (fib240_l >= 0.50) or (fib60_l >= 0.54)
        prem_s = (fib240_s >= 0.50) or (fib60_s >= 0.54)
        htf_disc_l = (fib240_l >= 0.57) or (fib60_l >= 0.61)
        htf_prem_s = (fib240_s >= 0.57) or (fib60_s >= 0.61)

        gate_l = base_gate and htf_bull and sarah_l and (c > ema15) and disc_l
        gate_s = base_gate and htf_bear and sarah_s and (c < ema15) and prem_s
        gate_htf_l = base_gate and htf_bull and sarah_l and (c > ema15) and htf_disc_l
        gate_htf_s = base_gate and htf_bear and sarah_s and (c < ema15) and htf_prem_s
        macro_bull_1h = (
            (not ctx["news_lock"]) and ctx["in_session"] and (not is_london)
            and (c > emam) and (ema200 > emad) and (c > ema15) and (chop < 53.2) and (rsi5 <= 65) and rm_l
        )
        macro_bear_1h = (
            (not ctx["news_lock"]) and ctx["in_session"]
            and (c < emam) and (ema50 < ema200) and (c < ema15) and (rsi5 >= 33) and rm_s
        )

        specialists = [
            ("1:ALEX", "8:MAX", "MAX_TREND_PULLBACK", 3,
             (macd_up or (rsi5 >= 43)) and ((c > ema9) or (d5 > 0)) and (vz >= 0.50),
             (macd_dn or (rsi5 <= 57)) and ((c < ema9) or (d5 < 0)) and (vz >= 0.50),
             (fib240_l >= 0.56) and (macd_up or (rsi5 >= 40) or (d5 > 0)),
             (fib240_s >= 0.56) and (macd_dn or (rsi5 <= 60) or (d5 < 0)), 1.35),
            ("2:MAYA", "5:LEO", "LEO_SWEEP_TRAP", 5,
             ((lw >= 1.15) or b_mss or bull_disp) and (vz >= 0.48),
             ((uw >= 1.15) or s_mss or bear_disp) and (vz >= 0.48),
             (fib240_l >= 0.56) and ((lw >= 1.12) or b_mss or (d5 > 0)),
             (fib240_s >= 0.56) and ((uw >= 1.12) or s_mss or (d5 < 0)), 1.35),
            ("3:MARCUS", "8:MAX", "MAX_BOX_BREAKOUT", 4,
             (chop < 52.8) and ((rpos60 <= 0.64) or (fib240_l >= 0.50)) and ((lw >= 1.05) or b_mss or bull_disp or (d5 > 0)) and (vz >= 0.44),
             (chop < 53.4) and ((rpos60 >= 0.36) or (fib240_s >= 0.50)) and ((uw >= 1.05) or s_mss or bear_disp or (d5 < 0)) and (vz >= 0.44),
             (fib240_l >= 0.53) and (chop < 52.5) and ((rpos60 <= 0.58) or (d5 > 0)),
             (fib240_s >= 0.53) and (chop < 53.0) and ((rpos60 >= 0.42) or (d5 < 0)), 1.36),
            ("4:NINA", "6:KAI", "KAI_FVG_BOS_RETEST", 4,
             (bull_fvg or (l <= sl20 * 1.0018) or (lw >= 1.18) or b_mss) and (vz >= 0.58),
             (bear_fvg or (h >= sh20 * 0.9982) or (uw >= 1.18) or s_mss) and (vz >= 0.58),
             (fib240_l >= 0.55) and (bull_fvg or (l <= sl20 * 1.002) or b_mss or (d5 > 0)),
             (fib240_s >= 0.55) and (bear_fvg or (h >= sh20 * 0.998) or s_mss or (d5 < 0)), 1.34),
            ("5:MAX", "7:NINA", "NINA_RANGE_BOX_FADE", 4,
             ((rpos60 <= 0.58) or l_grab or (fib240_l >= 0.52)) and ((lw >= 1.10) or b_mss or (d5 > 0)) and (vz >= 0.64),
             ((rpos60 >= 0.42) or u_grab or (fib240_s >= 0.52)) and ((uw >= 1.10) or s_mss or (d5 < 0)) and (vz >= 0.64),
             (fib240_l >= 0.55) and ((rpos60 <= 0.52) or l_grab or (lw >= 1.10) or (d5 > 0)),
             (fib240_s >= 0.55) and ((rpos60 >= 0.48) or u_grab or (uw >= 1.10) or (d5 < 0)), 1.35),
            ("6:SOPHIA", "5:LEO", "LEO_KILLZONE_SWEEP", 4,
             (kz_win or sb_win or (est_hr >= 18)) and (adx >= 14.5) and (vz >= 0.42),
             (kz_win or sb_win or (est_hr >= 18)) and (adx >= 14.5) and (vz >= 0.42),
             (fib240_l >= 0.57) and (kz_win or sb_win or (est_hr >= 18)) and ((lw >= 1.08) or b_mss or (d5 > 0)),
             (fib240_s >= 0.57) and (kz_win or sb_win or (est_hr >= 18)) and ((uw >= 1.08) or s_mss or (d5 < 0)), 1.35),
            ("7:DEREK", "6:KAI", "KAI_SMC_OTE_TREND", 5,
             ((fib240_l >= 0.53) or (fib60_l >= 0.57)) and (fib240_l <= 0.86) and (vz >= 0.52),
             ((fib240_s >= 0.53) or (fib60_s >= 0.57)) and (fib240_s <= 0.86) and (vz >= 0.52),
             (fib240_l >= 0.58) and (fib240_l <= 0.85) and ((lw >= 1.05) or (d5 > 0)),
             (fib240_s >= 0.58) and (fib240_s <= 0.85) and ((uw >= 1.05) or (d5 < 0)), 1.36),
            ("8:ELENA", "9:ELENA", "ELENA_VWAP_WICK_REV", 5,
             (c > ema9) and (b_mss or (lw >= 1.12)) and (vz >= 0.32),
             (c < ema9) and (s_mss or (uw >= 1.12)) and (vz >= 0.32),
             (fib240_l >= 0.57) and (c > ema9) and (b_mss or (lw >= 1.12) or (d5 > 0)),
             (fib240_s >= 0.57) and (c < ema9) and (s_mss or (uw >= 1.12) or (d5 < 0)), 1.32),
            ("9:SAM", "5:LEO", "LEO_LIQUIDITY_TRAP", 3,
             ((l_liq >= 35.5) or (u_liq >= 37.5) or l_grab) and (vz >= 0.56),
             ((u_liq >= 35.5) or (l_liq >= 37.5) or u_grab) and (vz >= 0.56),
             (fib240_l >= 0.54) and ((l_liq >= 36.0) or (u_liq >= 38.0) or l_grab) and (d5 > 0),
             (fib240_s >= 0.54) and ((u_liq >= 36.0) or (l_liq >= 38.0) or u_grab) and (d5 < 0), 1.35),
            ("10:OMAR", "8:MAX", "MAX_DELTA_MOMENTUM", 4,
             (((d5 > 0) and (d15 > 0)) or b_abs) and (vz >= 0.62),
             (((d5 < 0) and (d15 < 0)) or s_abs) and (vz >= 0.62),
             (fib240_l >= 0.56) and (((d5 > 0) and (d15 > 0)) or b_abs or (lw >= 1.15)),
             (fib240_s >= 0.56) and (((d5 < 0) and (d15 < 0)) or s_abs or (uw >= 1.15)), 1.35),
            ("11:LIAM", "9:ELENA", "ELENA_VWAP_VSA_POCKET", 4,
             (stop_b or (vz >= 0.80)) and (vz >= 0.70),
             (stop_s or (vz >= 0.80)) and (vz >= 0.70),
             (fib240_l >= 0.55) and (stop_b or (vz >= 0.45) or (c <= poc60)) and ((lw >= 1.10) or b_mss or (d5 > 0)),
             (fib240_s >= 0.55) and (stop_s or (vz >= 0.45) or (c >= poc60)) and ((uw >= 1.10) or s_mss or (d5 < 0)), 1.35),
        ]

        allow_1m = bool(ctx.get("allow_1m", True))
        spec_cds = ctx.get("specialist_cd_until") or {}
        cur_bar_ts = int(ctx.get("bar_ts", 0))

        spec_masks: Dict[str, Tuple[bool, bool]] = {}
        for aid, init_16, pb_style, prio, tl, ts_c, tl1h, ts1h, sl_m1 in specialists:
            m1_l = bool(gate_l and tl)
            m1_s = bool(gate_s and ts_c)
            spec_masks[aid] = (m1_l, m1_s)
            for tf_lbl, tf_rk, cond_l, cond_s, sl_m in [
                ("1h", 4, is_1h and macro_bull_1h and tl1h, is_1h and macro_bear_1h and ts1h, 1.20),
                ("15m", 3, is_15m and gate_htf_l and tl, is_15m and gate_htf_s and ts_c, 1.22),
                ("5m", 2, is_5m and gate_htf_l and tl, is_5m and gate_htf_s and ts_c, 1.22),
                ("1m", 1, m1_l, m1_s, sl_m1),
            ]:
                if tf_lbl == "1m" and not allow_1m:
                    continue
                if cur_bar_ts and cur_bar_ts < int(spec_cds.get(f"{aid}|{tf_lbl}", 0)):
                    continue
                if cond_l:
                    candidates.append({"orig_agent": aid, "initiator": init_16, "playbook": pb_style, "pb_prio": prio, "direction": "LONG", "tf": tf_lbl, "tf_rank": tf_rk, "sl_mult": sl_m, "is_pod": False})
                if cond_s:
                    candidates.append({"orig_agent": aid, "initiator": init_16, "playbook": pb_style, "pb_prio": prio, "direction": "SHORT", "tf": tf_lbl, "tf_rank": tf_rk, "sl_mult": sl_m, "is_pod": False})

        pod_specs = [
            ("POD_MARCUS_SOPHIA", "3:MARCUS", "6:SOPHIA", "8:MAX", "MAX_BOX_BREAKOUT", 4),
            ("POD_MAYA_SAM", "2:MAYA", "9:SAM", "5:LEO", "LEO_LIQUIDITY_TRAP", 5),
            ("POD_MAYA_LIAM", "2:MAYA", "11:LIAM", "9:ELENA", "ELENA_VWAP_VSA_POCKET", 5),
            ("POD_SOPHIA_LIAM", "6:SOPHIA", "11:LIAM", "9:ELENA", "ELENA_VWAP_VSA_POCKET", 4),
            ("POD_DEREK_OMAR", "7:DEREK", "10:OMAR", "6:KAI", "KAI_SMC_OTE_TREND", 5),
            ("POD_NINA_MARCUS", "4:NINA", "3:MARCUS", "6:KAI", "KAI_FVG_BOS_RETEST", 4),
        ]
        for pod_name, ag_a, ag_b, init_16, pb_style, prio in pod_specs:
            p1_l = spec_masks[ag_a][0] and spec_masks[ag_b][0]
            p1_s = spec_masks[ag_a][1] and spec_masks[ag_b][1]
            for tf_lbl, tf_rk, cond_l, cond_s, sl_m in [
                ("15m", 3, is_15m and p1_l, is_15m and p1_s, 1.22),
                ("5m", 2, is_5m and p1_l, is_5m and p1_s, 1.22),
                ("1m", 1, p1_l, p1_s, 1.35),
            ]:
                if tf_lbl == "1m" and not allow_1m:
                    continue
                if cur_bar_ts and cur_bar_ts < int(spec_cds.get(f"{pod_name}|{tf_lbl}", 0)):
                    continue
                if cond_l:
                    candidates.append({"orig_agent": pod_name, "initiator": init_16, "playbook": pb_style, "pb_prio": prio, "direction": "LONG", "tf": tf_lbl, "tf_rank": tf_rk, "sl_mult": sl_m, "is_pod": True})
                if cond_s:
                    candidates.append({"orig_agent": pod_name, "initiator": init_16, "playbook": pb_style, "pb_prio": prio, "direction": "SHORT", "tf": tf_lbl, "tf_rank": tf_rk, "sl_mult": sl_m, "is_pod": True})
    # Engine A verification: 16-Agent Gate (using vol_z_30), frozen dsa_pf, and frozen DAVID k-NN
    gold_meta = FROZEN_MODELS.get("XAUTUSD", {})
    dsa_map = gold_meta.get("dsa_pf", {})
    default_dsa_pf = float(gold_meta.get("default_dsa_pf", 1.35))
    sess_key = ctx["sess"]

    verified_cands: List[Dict[str, Any]] = []
    for cand in candidates:
        side = "BUY" if cand["direction"] == "LONG" else "SELL"
        _, conf_agents = _eval_gold_16_agents(side, cand["initiator"], cand["tf"], ctx)
        if side not in david_cache:
            david_cache[side] = query_david_memory("XAUTUSD", ctx["david_vec"], side)
        tw_wr, tw_pf = david_cache[side]
        cand["confirming_agents"] = conf_agents
        cand["dsa_pf"] = float(dsa_map.get(f"{dow}|{sess_key}|{cand['orig_agent']}", default_dsa_pf))
        cand["david_twins_wr"] = tw_wr
        cand["david_twins_pf"] = tw_pf
        verified_cands.append(cand)

    # Priority 1 (FLOOR_16AG): Exact combine_candidate_pool(floor_min_pf=1.05, floor_min_tw=48.0, max_chop=65.0)
    chosen_best = None
    chosen_votes: List[str] = []
    chosen_from = ""
    best_floor_score = (-1, -1.0, -1, -1)

    if chop <= 65.0:
        for direc in ("LONG", "SHORT"):
            d_cands = [x for x in verified_cands if x["direction"] == direc]
            if not d_cands:
                continue
            d_cands.sort(
                key=lambda x: (-x["tf_rank"], -x["dsa_pf"], -len(x["confirming_agents"]), -x["pb_prio"], x["orig_agent"])
            )
            best_d = d_cands[0]
            if best_d["dsa_pf"] < 1.05 or best_d["david_twins_wr"] < 48.0:
                continue
            f_score = (best_d["tf_rank"], best_d["dsa_pf"], len(best_d["confirming_agents"]), len(d_cands))
            if f_score > best_floor_score:
                best_floor_score = f_score
                chosen_best = best_d
                chosen_votes = ["FLOOR_16AG"]
                chosen_from = "FLOOR_16AG"

    # Priority 2 (JUDAS_4H): 5m 4H Liquidity Sweep w/ Exact Parabolic Shield (block ONLY when ADX>=48 AND Chop<=30)
    parabolic_judas_blocked = (adx >= 48.0) and (chop <= 30.0)
    if (
        chosen_best is None
        and dow < 5
        and cme_ok
        and is_5m
        and (not parabolic_judas_blocked)
        and (not ctx["news_lock"])
        and (ctx["spread"] <= 0.65)
        and (est_hr not in (13, 14, 15, 16, 17))
    ):
        rk_base = max(3.8, min(11.0, 1.25 * ctx["atr_5m"]))
        rm_l = (ctx["room_h240"] >= 1.10 * rk_base) or (ctx["room_h60"] >= 1.00 * rk_base)
        rm_s = (ctx["room_l240"] >= 1.10 * rk_base) or (ctx["room_l60"] >= 1.00 * rk_base)
        l2_r = ctx["l2_ratio"]

        judas_l = (
            ((l <= sl20) or l_grab) and (c > sl20) and (c > o) and (c >= ema9)
            and ((lw >= 1.15) or b_mss) and (d5 > 0) and (l2_r >= 1.02) and (vz >= 0.60)
            and (rpos60 <= 0.40) and (bpos240 <= 0.50) and (chop < 55.0)
            and (ctx["cvd_div_20_bull"] or b_abs) and rm_l
        )
        judas_s = (
            ((h >= sh20) or u_grab) and (c < sh20) and (c < o) and (c <= ema9)
            and ((uw >= 1.15) or s_mss) and (d5 < 0) and (l2_r <= 0.98) and (vz >= 0.60)
            and (rpos60 >= 0.60) and (bpos240 >= 0.50) and (chop < 55.0)
            and (ctx["cvd_div_20_bear"] or s_abs) and rm_s
        )
        judas_dir = "LONG" if judas_l else ("SHORT" if judas_s else None)
        if judas_dir is not None:
            side = "BUY" if judas_dir == "LONG" else "SELL"
            _, conf_agents = _eval_gold_16_agents(side, "5:LEO", "5m", ctx)
            tw_wr, tw_pf = david_cache.get(side) or query_david_memory("XAUTUSD", ctx["david_vec"], side)
            chosen_best = {
                "orig_agent": "L2_JUDAS_4H_SWEEP",
                "initiator": "5:LEO",
                "playbook": "LEO_JUDAS_4H_SWEEP",
                "direction": judas_dir,
                "tf": "5m",
                "sl_mult": 1.35,
                "confirming_agents": conf_agents,
                "david_twins_wr": tw_wr,
                "david_twins_pf": tw_pf,
            }
            chosen_votes = ["JUDAS_4H_SWEEP"]
            chosen_from = "L2_JUDAS_4H_SWEEP"

    # Priority 3 (MASTER_24H_ASIA_NY_PEAK): Peak Asia + NY 24-Hour SL-Hunt L2 Patterns (London 07-12 UTC & Fri>20:30 UTC Muted)
    spec_cds_top = ctx.get("specialist_cd_until") or {}
    cur_bar_ts_top = int(ctx.get("bar_ts", 0))
    fri_late_lock = (dow == 4) and (hm_utc > (20 * 60 + 30))
    if chosen_best is None and (not fri_late_lock) and (not ctx["news_lock"]) and (ctx["spread"] <= 0.65) and not (7 <= utc_hr < 13):
        rng_i = max(h - l, 0.10)
        is_b = (c > o) and ((c - o) >= 0.35 * rng_i)
        is_s = (c < o) and ((o - c) >= 0.35 * rng_i)
        l2_r = ctx["l2_ratio"]
        pat_dir = None
        pat_name = ""
        pat_cd = 0

        if adx >= 20.0 and (not cur_bar_ts_top or cur_bar_ts_top >= int(spec_cds_top.get("24H_TREND_PB_L2|15m", 0))):
            if (ema50 > ema200 + 2.0) and ((ctx["sh30"] - ctx["min_l_7"]) >= 4.0) and (ctx["min_l_5"] < ctx["sl15"]) and (c > ctx["sl15"]) and is_b and (l2_r >= 1.02) and (d5 > 0):
                pat_dir, pat_name, pat_cd = "LONG", "24H_TREND_PB_L2", 1200
            elif (ema50 < ema200 - 2.0) and ((ctx["max_h_7"] - ctx["sl30"]) >= 4.0) and (ctx["max_h_5"] > ctx["sh15"]) and (c < ctx["sh15"]) and is_s and (l2_r <= 0.98) and (d5 < 0):
                pat_dir, pat_name, pat_cd = "SHORT", "24H_TREND_PB_L2", 1200

        if pat_dir is None and (not cur_bar_ts_top or cur_bar_ts_top >= int(spec_cds_top.get("24H_2H_SWEEP_L2OF|15m", 0))):
            if (ctx["min_l_7"] < ctx["rl120"] - 1.0) and (c > ctx["rl120"] + 0.5) and is_b and (l2_r >= 1.04) and (d5 > 0) and (d15 > -0.1):
                pat_dir, pat_name, pat_cd = "LONG", "24H_2H_SWEEP_L2OF", 1500
            elif (ctx["max_h_7"] > ctx["rh120"] + 1.0) and (c < ctx["rh120"] - 0.5) and is_s and (l2_r <= 0.96) and (d5 < 0) and (d15 < 0.1):
                pat_dir, pat_name, pat_cd = "SHORT", "24H_2H_SWEEP_L2OF", 1500

        if pat_dir is not None:
            side = "BUY" if pat_dir == "LONG" else "SELL"
            _, conf_agents = _eval_gold_16_agents(side, "5:LEO", "15m", ctx)
            tw_wr, tw_pf = david_cache.get(side) or query_david_memory("XAUTUSD", ctx["david_vec"], side)
            chosen_best = {
                "orig_agent": pat_name,
                "initiator": pat_name,
                "playbook": pat_name,
                "direction": pat_dir,
                "tf": "15m",
                "sl_mult": 1.0,
                "confirming_agents": conf_agents or [pat_name],
                "david_twins_wr": tw_wr,
                "david_twins_pf": tw_pf,
                "pattern_cd_secs": pat_cd,
            }
            chosen_votes = [pat_name]
            chosen_from = pat_name

    if not chosen_best:
        return None

    # Exact MASTER_24H_ASIA_NY_PEAK SL & Breathing Geometry (simulate_1mgc_causal L406-409):
    # - 24H Patterns: init_risk_pts = clip(atr_1m * 2.5, 5.5, 11.0), exit_sd = init_risk_pts, sl_dist = tick(clip((init_risk_pts / 0.85) * 0.68, 3.2, 7.0))
    # - Floor / Judas: init_risk_pts = clip(0.85 * orig_sl, 3.23, 9.35), exit_sd = init_risk_pts, sl_dist = tick(clip((init_risk_pts / 0.85) * 0.68, 3.2, 7.0))
    tf = chosen_best["tf"]
    if chosen_from in ("24H_TREND_PB_L2", "24H_2H_SWEEP_L2OF"):
        base_sl = round(max(5.50, min(11.00, ctx["atr_1m"] * 2.5)), 2)
    elif chosen_from == "L2_JUDAS_4H_SWEEP":
        rk_j = max(3.80, min(11.00, 1.25 * ctx["atr_5m"]))
        base_sl = round(max(3.23, min(9.35, 0.85 * rk_j)), 2)
    else:
        orig_sl = max(3.80, min(11.00, chosen_best["sl_mult"] * ctx["atr_5m"]))
        base_sl = round(max(3.23, min(9.35, 0.85 * orig_sl)), 2)

    raw_sl_d = max(3.20, min(7.00, (base_sl / 0.85) * 0.68))
    sl_dist = round(round(raw_sl_d * 10.0) / 10.0, 2)
    sl_tier = "GOLD_24H_0.68"
    exit_sd = base_sl
    sr_info = compute_sr_targets(c, exit_sd, chosen_best["direction"], ctx, max_wall_r=3.60)
    max_hold = 180 if tf in ("15m", "1h") else 120
    v_cnt = 5 if chosen_from == "L2_JUDAS_4H_SWEEP" else (4 if chosen_from == "FLOOR_16AG" else len(chosen_votes))

    return {
        "symbol": "XAUTUSD",
        "direction": chosen_best["direction"],
        "tf": tf,
        "setup_agent": chosen_best["orig_agent"],
        "initiator": chosen_best["initiator"],
        "orig_agent": chosen_best["orig_agent"],
        "playbook": chosen_best["playbook"],
        "chosen_from": chosen_from,
        "member_profiles": chosen_votes,
        "vote_count": v_cnt,
        "confirming_count": len(chosen_best["confirming_agents"]),
        "david_twins_wr": chosen_best["david_twins_wr"],
        "david_twins_pf": chosen_best["david_twins_pf"],
        "sl_dist": sl_dist,
        "exit_sd": exit_sd,
        "sl_tier": sl_tier,
        "max_hold_mins": max_hold,
        "partials_spec": [],  # Gold uses dynamic Chart 1H-6H S/R Wall & Ceiling TP
        "pattern_cd_secs": int(chosen_best.get("pattern_cd_secs", 0)),
        "sr_info": sr_info,
    }


# ==============================================================================
# 2. BITCOIN (BTCUSD) — MERGE_1_SUPER_CONFLUENCE_OR_15M (M1+M2+M5 + 3-Tier SL)
# ==============================================================================
def compute_btc_adaptive_sl_live(ctx: Dict[str, Any], direction: str, tf_label: str, raw_sl_dist: float, sl_mode: str) -> Tuple[float, float, str]:
    sk = ctx["sess"]
    bw = float(ctx["box_w60"])
    is_trend = bool(ctx["ker_1h"] >= 0.18)
    ref = max(360.0, min(960.0, raw_sl_dist))

    if sl_mode == "TF_SESS_NYCAP":
        tm = {"1h": 0.45, "5m": 0.60, "1m": 0.78, "15m": 0.82}.get(tf_label, 0.70)
        sm = {"LONDON": 0.78, "ASIA": 0.90, "NEW_YORK": 0.88}[sk]
        fl = {"1h": 130.0, "5m": 175.0, "1m": 230.0, "15m": 250.0}.get(tf_label, 195.0)
        return round(max(fl, min(520.0, ref * tm * sm)), 2), round(ref, 2), "MULTI_SL_TF_SESS_NYCAP"
    if sl_mode == "FOUR_TIER_SAFE":
        coil_t = 250.0 if bw < 320.0 else (340.0 if bw < 520.0 else 430.0)
        atr_t = ref * (0.62 if bw < 320.0 else (0.76 if bw < 520.0 else 0.82))
        base = 0.55 * coil_t + 0.45 * atr_t
        tm = {"1h": 0.78, "5m": 0.88, "15m": 1.08, "1m": 1.12}.get(tf_label, 1.0)
        sm = {"LONDON": 0.88, "ASIA": 0.99, "NEW_YORK": 1.02}[sk]
        rg = 1.06 if is_trend else 0.97
        return round(max(170.0, min(520.0, base * tm * sm * rg)), 2), round(ref, 2), "MULTI_SL_4TIER_SAFE"
    if sl_mode == "FOUR_TIER_RR":
        base = 195.0 if bw < 320.0 else (285.0 if bw < 520.0 else 360.0)
        tm = {"1h": 0.75, "5m": 0.84, "15m": 1.12, "1m": 1.15}.get(tf_label, 1.0)
        sm = {"LONDON": 0.86, "ASIA": 0.98, "NEW_YORK": 1.00}[sk]
        rg = 1.08 if is_trend else 0.95
        return round(max(135.0, min(440.0, base * tm * sm * rg)), 2), round(ref, 2), "MULTI_SL_4TIER_RR"
    if sl_mode == "TF_SESS_V2":
        tm = {"1h": 0.45, "5m": 0.62, "1m": 0.80, "15m": 0.85}.get(tf_label, 0.72)
        sm = {"LONDON": 0.80, "ASIA": 0.92, "NEW_YORK": 1.02}[sk]
        fl = {"1h": 130.0, "5m": 180.0, "1m": 240.0, "15m": 260.0}.get(tf_label, 200.0)
        return round(max(fl, min(650.0, ref * tm * sm)), 2), round(ref, 2), "MULTI_SL_TF_SESS_V2"
    return round(ref, 2), round(ref, 2), "BASE_STRUCT_360"


def evaluate_btc_signal(ctx: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Evaluates BTCUSD MERGE_1_SUPER_CONFLUENCE_OR_15M:
    - 11 BTC Volatility-Coil Specialists + 6 Pods + 5 L2 Coil Judas Trap Agents
    - evaluate_16_agents_btc 3-Domain Confirmation
    - Trained 21-Slot Day x Session Router + Cross-Roster M1+M2+M5 Quorum
    - route_final_master 3-Tier Multi-SL & Maker Multi-TP Lifecycle
    """
    c, o, h, l = ctx["c"], ctx["o"], ctx["h"], ctx["l"]
    ema50, ema60, ema240, emad, emam = ctx["ema50"], ctx["ema60"], ctx["ema240"], ctx["emad"], ctx["emam"]
    rsi5, vz, lw, uw = ctx["rsi5"], ctx["vz"], ctx["lw_rng"], ctx["uw_rng"]
    d5, d15, db_imb = ctx["d5"], ctx["d15"], ctx["db_imb"]
    fib240_l, fib240_s = ctx["fib240_l"], ctx["fib240_s"]
    u_liq, l_liq = ctx["u_liq"], ctx["l_liq"]
    est_hr, utc_hr, mins, dow = ctx["est_hr"], ctx["utc_hr"], ctx["mins"], ctx["dow"]
    spec_cds = ctx.get("specialist_cd_until") or {}
    cur_bar_ts = int(ctx.get("bar_ts", 0))

    # Priority 0 (MASTER_BTC_24H_L2_UPGRADED): 24H_BTC_TREND_PB_KZ (00-04 & 13-17 UTC, 5.0R Runner)
    if (not ctx["news_lock"]) and (ctx["spread"] <= 20.0) and ((0 <= utc_hr < 4) or (13 <= utc_hr < 17)):
        if not cur_bar_ts or cur_bar_ts >= int(spec_cds.get("24H_BTC_TREND_PB_KZ|15m", 0)):
            ema50_15m = float(ctx.get("ema50_15m", ema50))
            ema200_15m = float(ctx.get("ema200_15m", ema240))
            adx15_ewm = float(ctx.get("adx15_ewm", ctx["adx"]))
            if adx15_ewm >= 20.0:
                rng_b = max(h - l, 1e-6)
                is_b = (c > o) and ((c - o) >= 0.35 * rng_b)
                is_s = (c < o) and ((o - c) >= 0.35 * rng_b)
                l2_r = ctx["l2_ratio"]
                b25 = (ema50_15m > ema200_15m * 1.001) and (((ctx["sh30"] - ctx["min_l_7"]) / max(c, 1.0)) >= 0.0025) and (ctx["min_l_5"] < ctx["sl15"]) and (c > ctx["sl15"]) and is_b and (l2_r >= 1.02) and (d5 > 0)
                s25 = (ema50_15m < ema200_15m * 0.999) and (((ctx["max_h_7"] - ctx["sl30"]) / max(c, 1.0)) >= 0.0025) and (ctx["max_h_5"] > ctx["sh15"]) and (c < ctx["sh15"]) and is_s and (l2_r <= 0.98) and (d5 < 0)
                if b25 or s25:
                    direc_kz = "LONG" if b25 else "SHORT"
                    side_kz = "BUY" if b25 else "SELL"
                    tw_wr_kz, tw_pf_kz = query_david_memory("BTCUSD", ctx["david_vec"], side_kz)
                    sl_d_kz = round(min(c * 0.0095, max(c * 0.0045, ctx["atr_1m"] * 4.0)) * 2.0) / 2.0
                    sr_kz = compute_sr_targets(c, sl_d_kz, direc_kz, ctx, max_wall_r=5.0)
                    return {
                        "symbol": "BTCUSD",
                        "direction": direc_kz,
                        "tf": "15m",
                        "setup_agent": "24H_BTC_TREND_PB_KZ",
                        "initiator": "24H_BTC_TREND_PB_KZ",
                        "orig_agent": "24H_BTC_TREND_PB_KZ",
                        "playbook": "24H_BTC_TREND_PB_KZ",
                        "chosen_from": "24H_BTC_TREND_PB_KZ",
                        "member_profiles": ["24H_BTC_TREND_PB_KZ"],
                        "david_twins_wr": tw_wr_kz,
                        "david_twins_pf": tw_pf_kz,
                        "vote_count": 6,
                        "confirming_count": 12,
                        "sl_dist": sl_d_kz,
                        "exit_sd": sl_d_kz,
                        "sl_tier": "24H_L2_SL_HUNT",
                        "max_hold_mins": 300,
                        "partials_spec": [],
                        "outer_tp_r": 5.0,
                        "fast_24h_be": True,
                        "pattern_cd_secs": 1200,
                        "sr_info": sr_kz,
                    }

    # Priority 1: Locked MERGE_1_VPS_EXACT_MASTER with IS-only (14, 15, 22 UTC) Reversal-Fade Mute
    if utc_hr in (14, 15, 22):
        return None

    is_5m = (mins % 5) == 0
    is_15m = (mins % 15) == 0
    is_1h = (mins == 0)

    atr60 = ctx["atr_60m"]
    h60, l60 = ctx["rh60"], ctx["rl60"]
    h240, l240 = ctx["rh240"], ctx["rl240"]
    sq60 = (h60 - l60) < 1.00 * atr60
    sq60_92 = (h60 - l60) < 0.92 * atr60
    sq60_85 = (h60 - l60) < 0.85 * atr60
    sq240 = (h240 - l240) < 2.60 * atr60
    mac_up_4h = (ema60 > emad) and (ema240 > emam)
    mac_dn_4h = (ema60 < emad) and (ema240 < emam)
    kz_active = bool(ctx["kz_win"] or (est_hr >= 18) or (est_hr <= 11))
    base_gate = (not ctx["news_lock"]) and (ctx["spread"] <= 20.0)

    g5_l = base_gate and sq60 and (c < l60) and (d5 < 0) and (d15 < 0)
    g5_s = base_gate and sq60 and (c > h60) and (d5 > 0) and (d15 > 0)
    g15_l = base_gate and sq60 and (c < l60) and (d5 < 0)
    g15_s = base_gate and sq60 and (c > h60) and (d5 > 0)

    specialists = [
        ("1:ALEX", g5_l and (rsi5 <= 48), g5_s and (rsi5 >= 52), g15_l and (rsi5 <= 48), g15_s and (rsi5 >= 52)),
        ("2:MAYA", g5_l and ((lw >= 0.12) or (c < o)), g5_s and ((uw >= 0.12) or (c > o)), g15_l and ((lw >= 0.12) or (c < o)), g15_s and ((uw >= 0.12) or (c > o))),
        ("3:MARCUS", g5_l, g5_s, g15_l and sq60_92, g15_s and sq60_92),
        ("4:NINA", g5_l and sq240, g5_s and sq240, g15_l and (sq240 or (d15 < 0)), g15_s and (sq240 or (d15 > 0))),
        ("5:MAX", base_gate and sq240 and (c < l240) and (d5 < 0) and (d15 < 0), base_gate and sq240 and (c > h240) and (d5 > 0) and (d15 > 0), base_gate and sq240 and (c < l240) and (d5 < 0), base_gate and sq240 and (c > h240) and (d5 > 0)),
        ("6:SOPHIA", g5_l and kz_active, g5_s and kz_active, g15_l and kz_active, g15_s and kz_active),
        ("7:DEREK", g5_l and (fib240_l >= 0.42), g5_s and (fib240_s >= 0.42), g15_l and (fib240_l >= 0.42), g15_s and (fib240_s >= 0.42)),
        ("8:ELENA", g5_l and (c < ema50) and (rsi5 <= 50), g5_s and (c > ema50) and (rsi5 >= 50), g15_l and (c < ema50) and (rsi5 <= 50), g15_s and (c > ema50) and (rsi5 >= 50)),
        ("9:SAM", g5_l and ((l_liq >= 24.0) or (u_liq >= 24.0)), g5_s and ((u_liq >= 24.0) or (l_liq >= 24.0)), g15_l and ((l_liq >= 24.0) or (u_liq >= 24.0)), g15_s and ((u_liq >= 24.0) or (l_liq >= 24.0))),
        ("10:OMAR", g5_l and ((d15 < 0) or (db_imb <= -0.02)), g5_s and ((d15 > 0) or (db_imb >= 0.02)), g15_l and ((d15 < 0) or (db_imb <= -0.02)), g15_s and ((d15 > 0) or (db_imb >= 0.02))),
        ("11:LIAM", g5_l and (sq60_85 or (vz >= 0.20)), g5_s and (sq60_85 or (vz >= 0.20)), g15_l and (sq60_85 or (vz >= 0.20)), g15_s and (sq60_85 or (vz >= 0.20))),
    ]

    raw_hits: List[Dict[str, Any]] = []
    spec_masks: Dict[str, Tuple[bool, bool, bool, bool]] = {}
    raw_sl_btc = max(360.0, min(1200.0, 1.80 * ctx["atr_5m"]))
    allow_1m = bool(ctx.get("allow_1m", True))

    for aid, c5_l, c5_s, c15_l, c15_s in specialists:
        spec_masks[aid] = (bool(c5_l), bool(c5_s), bool(c15_l), bool(c15_s))
        m1_l = bool(c5_l and sq240 and (c < l240))
        m1_s = bool(c5_s and sq240 and (c > h240))
        for tf_lbl, tf_rk, f_l, f_s in [
            ("1h", 4, is_1h and c15_l, is_1h and c15_s),
            ("15m", 3, is_15m and c15_l, is_15m and c15_s),
            ("5m", 2, is_5m and c5_l, is_5m and c5_s),
            ("1m", 1, m1_l, m1_s),
        ]:
            if tf_lbl == "1m" and not allow_1m:
                continue
            if cur_bar_ts and cur_bar_ts < int(spec_cds.get(f"{aid}|{tf_lbl}", 0)):
                continue
            pb_ag, pb_st, pb_pr = PLAYBOOK_MAP[aid]
            if f_l:
                raw_hits.append({"orig_agent": aid, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "BUY", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl_btc})
            if f_s:
                raw_hits.append({"orig_agent": aid, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "SELL", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl_btc})

    pod_specs = [
        ("POD_MARCUS_SOPHIA", "3:MARCUS", "6:SOPHIA"),
        ("POD_MAYA_SAM", "2:MAYA", "9:SAM"),
        ("POD_MAYA_LIAM", "2:MAYA", "11:LIAM"),
        ("POD_SOPHIA_LIAM", "6:SOPHIA", "11:LIAM"),
        ("POD_DEREK_OMAR", "7:DEREK", "10:OMAR"),
        ("POD_NINA_MARCUS", "4:NINA", "3:MARCUS"),
    ]
    for pod_name, ag_a, ag_b in pod_specs:
        c5_l = spec_masks[ag_a][0] and spec_masks[ag_b][0]
        c5_s = spec_masks[ag_a][1] and spec_masks[ag_b][1]
        c15_l = spec_masks[ag_a][2] and spec_masks[ag_b][2]
        c15_s = spec_masks[ag_a][3] and spec_masks[ag_b][3]
        p1_l = c5_l and sq240 and (c < l240)
        p1_s = c5_s and sq240 and (c > h240)
        pb_ag, pb_st, pb_pr = PLAYBOOK_MAP[pod_name]
        for tf_lbl, tf_rk, f_l, f_s in [
            ("1h", 4, is_1h and c15_l, is_1h and c15_s),
            ("15m", 3, is_15m and c15_l, is_15m and c15_s),
            ("5m", 2, is_5m and c5_l, is_5m and c5_s),
            ("1m", 1, p1_l, p1_s),
        ]:
            if tf_lbl == "1m" and not allow_1m:
                continue
            if cur_bar_ts and cur_bar_ts < int(spec_cds.get(f"{pod_name}|{tf_lbl}", 0)):
                continue
            if f_l:
                raw_hits.append({"orig_agent": pod_name, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "BUY", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl_btc})
            if f_s:
                raw_hits.append({"orig_agent": pod_name, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "SELL", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl_btc})

    has_live_l2 = bool(ctx.get("l2_ts", 0.0) > 0.0)
    l2_agents = [
        ("L2_COIL60_JUDAS_TRAP", g5_l and sq240 and (c < l240), g5_s and sq240 and (c > h240), g15_l, g15_s),
        ("L2_COIL_MACRO_SUPPLY_TRAP", base_gate and mac_up_4h and sq240 and (c < l240) and (d5 < 0), base_gate and mac_dn_4h and sq240 and (c > h240) and (d5 > 0), base_gate and mac_up_4h and sq60 and (c < l60) and (d5 < 0), base_gate and mac_dn_4h and sq60 and (c > h60) and (d5 > 0)),
        ("L2_COIL240_LIQ_TRAP", base_gate and sq240 and (c < l240) and (d5 < 0) and (d15 < 0), base_gate and sq240 and (c > h240) and (d5 > 0) and (d15 > 0), base_gate and sq240 and (c < l240) and (d5 < 0), base_gate and sq240 and (c > h240) and (d5 > 0)),
        ("L2_DELTA_COIL_ABSORPTION", base_gate and sq60_85 and sq240 and (c < l240) and (d5 < 0) and (d15 < 0), base_gate and sq60_85 and sq240 and (c > h240) and (d5 > 0) and (d15 > 0), base_gate and sq60_85 and (c < l60) and (d5 < 0) and ((db_imb <= -0.03) or (vz >= 0.45) or has_live_l2), base_gate and sq60_85 and (c > h60) and (d5 > 0) and ((db_imb >= 0.03) or (vz >= 0.45) or has_live_l2)),
        ("L2_COIL120_JUDAS_TRAP", g5_l, g5_s, base_gate and sq60_92 and (c < l60) and (d5 < 0) and (d15 < 0), base_gate and sq60_92 and (c > h60) and (d5 > 0) and (d15 > 0)),
    ]
    for l2_id, c5_l, c5_s, c15_l, c15_s in l2_agents:
        pb_ag, pb_st, pb_pr = PLAYBOOK_MAP[l2_id]
        for tf_lbl, tf_rk, f_l, f_s in [
            ("1h", 4, is_1h and c15_l, is_1h and c15_s),
            ("15m", 3, is_15m and c15_l, is_15m and c15_s),
            ("5m", 2, is_5m and c5_l, is_5m and c5_s),
        ]:
            if cur_bar_ts and cur_bar_ts < int(spec_cds.get(f"{l2_id}|{tf_lbl}", 0)):
                continue
            if f_l:
                raw_hits.append({"orig_agent": l2_id, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "BUY", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl_btc})
            if f_s:
                raw_hits.append({"orig_agent": l2_id, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "SELL", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl_btc})

    if not raw_hits:
        return None

    # Embargoed Frozen 21-Slot Day x Session Router lookup (evaluated across ALL co-firing candidates!)
    slot_key = f"{dow}|{ctx['sess']}"
    btc_router = FROZEN_MODELS.get("BTCUSD", {}).get("router", {})
    if slot_key in btc_router.get("top2", {}):
        top2_set = set(btc_router["top2"][slot_key])
        pf1_set = set(btc_router.get("top2_pf1", {}).get(slot_key, []))
    else:
        ds_slot = BTC_DAY_SESSION_ROUTER.get((dow, ctx["sess"]))
        top2_set = {ds_slot[0][0], ds_slot[1][0]} if ds_slot else set()
        pf1_set = {ag for ag, pf_v in (ds_slot or ()) if pf_v >= 1.05}

    for side in ("BUY", "SELL"):
        grp = [x for x in raw_hits if x["direction"] == side]
        if not grp:
            continue
        co_orig = list(dict.fromkeys(g["orig_agent"] for g in grp))
        co_fire_cnt = len(co_orig)

        def _btc_router_rank(item: Dict[str, Any]) -> Tuple[int, int, int, str]:
            ag = item["orig_agent"]
            r_rk = 3 if ag in pf1_set else (2 if ag == "L2_COIL_MACRO_SUPPLY_TRAP" else (1 if (ag in top2_set or ag in BTC_COIL_CORE_AGENTS) else 0))
            return (-item["tf_rank"], -r_rk, -item["pb_prio"], ag)

        grp.sort(key=_btc_router_rank)
        tw_wr, tw_pf = query_david_memory("BTCUSD", ctx["david_vec"], side)
        d_60 = (tw_wr >= 60.0) and (tw_pf >= 1.45)
        d_55 = (tw_wr >= 55.0) and (tw_pf >= 1.25)
        d_50 = (tw_wr >= 50.0) and (tw_pf >= 1.05)
        ema240_ok = ((ema240 >= emam) or (d15 < 0)) if side == "BUY" else ((ema240 <= emam) or (d15 > 0))

        winning_pack = None
        winning_score = (-1, -1, -1, -1, -1)

        for cand_item in grp:
            best = dict(cand_item)
            best["co_fire_count"] = co_fire_cnt

            # evaluate_16_agents_btc
            initiator = best["initiator"]
            ker1h, ter, bpos60, bpos240 = ctx["ker_1h"], ctx["ter_ratio"], ctx["rpos60"], ctx["bpos240"]
            l2_5, l2_max = ctx["l2_ratio"], ctx["l2_max"]
            vol_z, delta_z, rsi = ctx["vol_z_30"], ctx["delta_z"], ctx["rsi14"]
            atr = max(ctx["atr_1m"], 10.0)
            confirming = [initiator, "16:RYAN"]
            hard_vetoes = []
            dom_vol, dom_l2 = False, False

            if ker1h < 0.12 and ter < 3.0 and best["tf"] == "1m":
                hard_vetoes.append("1:MARCUS")
            elif (side == "BUY" and c >= ema60 * 0.998) or (side == "SELL" and c <= ema60 * 1.002):
                confirming.append("1:MARCUS")

            if side == "BUY" and bpos60 > 0.96 and ctx["roc_5m"] < 0.8 * atr:
                hard_vetoes.append("2:ARTHUR")
            elif side == "SELL" and bpos60 < 0.04 and ctx["roc_5m"] > -0.8 * atr:
                hard_vetoes.append("2:ARTHUR")
            else:
                confirming.append("2:ARTHUR")

            if ctx["news_lock"]:
                hard_vetoes.append("3:BEN")
            else:
                confirming.append("3:BEN")

            if (side == "BUY" and (ctx["roc_15m"] > 0 or ctx["cvd_div_bull"])) or (side == "SELL" and (ctx["roc_15m"] < 0 or ctx["cvd_div_bear"])):
                confirming.append("4:OWEN")
            if (side == "BUY" and (l <= ctx["sl20"] + 0.5 * atr or ctx["cvd_div_bull"])) or (side == "SELL" and (h >= ctx["sh20"] - 0.5 * atr or ctx["cvd_div_bear"])):
                if "5:LEO" not in confirming:
                    confirming.append("5:LEO")
            if (side == "BUY" and (ctx["bull_fvg"] or ctx["bos_bull"] or bpos240 <= 0.45)) or (side == "SELL" and (ctx["bear_fvg"] or ctx["bos_bear"] or bpos240 >= 0.55)):
                if "6:KAI" not in confirming:
                    confirming.append("6:KAI")
            if (side == "BUY" and bpos60 <= 0.35) or (side == "SELL" and bpos60 >= 0.65):
                if "7:NINA" not in confirming:
                    confirming.append("7:NINA")
            if (side == "BUY" and (ctx["bos_bull"] or ctx["roc_15m"] > 0)) or (side == "SELL" and (ctx["bos_bear"] or ctx["roc_15m"] < 0)):
                if "8:MAX" not in confirming:
                    confirming.append("8:MAX")
            if (side == "BUY" and (ctx["vwap_z"] <= -0.30 or lw >= 0.25)) or (side == "SELL" and (ctx["vwap_z"] >= 0.30 or uw >= 0.25)):
                if "9:ELENA" not in confirming:
                    confirming.append("9:ELENA")

            in_kz = not (14 <= est_hr <= 16)
            if in_kz:
                confirming.append("10:ZOE")

            is_coil_trap = best["orig_agent"] in BTC_COIL_TRAP_AGENTS
            if ctx["spread"] > 20.0:
                hard_vetoes.append("11:SAM")
            elif is_coil_trap:
                dom_l2 = True
                if "11:SAM" not in confirming:
                    confirming.append("11:SAM")
            elif side == "BUY" and l2_5 < 0.38 and db_imb < -0.25 and lw < 0.25:
                hard_vetoes.append("11:SAM")
            elif side == "SELL" and l2_5 > 2.20 and db_imb > 0.25 and uw < 0.25:
                hard_vetoes.append("11:SAM")
            else:
                if side == "BUY" and (l2_5 >= 0.78 or db_imb >= -0.05 or ctx["l2_abs_bull"] or l2_max >= 1.06 or lw >= 0.16):
                    dom_l2 = True
                    if "11:SAM" not in confirming:
                        confirming.append("11:SAM")
                elif side == "SELL" and (l2_5 <= 1.25 or db_imb <= 0.05 or ctx["l2_abs_bear"] or l2_max >= 1.06 or uw >= 0.16):
                    dom_l2 = True
                    if "11:SAM" not in confirming:
                        confirming.append("11:SAM")

            if vol_z < -2.1:
                hard_vetoes.append("12:JACK")
            elif is_coil_trap:
                if vol_z >= -1.2:
                    dom_vol = True
                    confirming.append("12:JACK")
            else:
                if side == "BUY" and (lw >= 0.14 or delta_z >= -0.90 or db_imb >= -0.05 or vol_z >= -0.60 or c >= o):
                    dom_vol = True
                    confirming.append("12:JACK")
                elif side == "SELL" and (uw >= 0.14 or delta_z <= 0.90 or db_imb <= 0.05 or vol_z >= -0.60 or c <= o):
                    dom_vol = True
                    confirming.append("12:JACK")

            if (not is_coil_trap) and ((side == "BUY" and rsi >= 85.0) or (side == "SELL" and rsi <= 15.0)):
                hard_vetoes.append("13:CLARA")
            else:
                confirming.append("13:CLARA")

            if hard_vetoes or not (dom_vol and dom_l2):
                continue

            is_ds_top2 = best["orig_agent"] in top2_set
            is_ds_pf1 = best["orig_agent"] in pf1_set
            is_coil_core = best["orig_agent"] in BTC_COIL_CORE_AGENTS

            member_profiles: List[str] = []
            distinct_rosters = set()
            if is_ds_pf1 and d_60:
                member_profiles.extend(["CHAMP_1_MAX_PROFIT", "CHAMP_2_DAILY_100PCT_MEMORY", "CHAMP_5_MTF_DAILY_SNIPER"])
                distinct_rosters.add("R6_DAY_TIME_PROFITABLE_PF100")
            if best["tf"] in ("5m", "15m", "1h") and d_55 and ((is_ds_pf1 and ema240_ok) or best["orig_agent"] == "L2_COIL_MACRO_SUPPLY_TRAP"):
                member_profiles.append("CHAMP_3_LOW_DD_ELITE")
                distinct_rosters.add("R8_DAY_TIME_EMA240_GUARDIAN")
            if is_ds_pf1 and best["co_fire_count"] >= 3 and d_60:
                member_profiles.append("CHAMP_4_MTF_80WR_SNIPER")
                distinct_rosters.add("R9_DAY_TIME_COFIRE_SNIPER")
            if (is_ds_top2 or is_coil_core) and d_50:
                member_profiles.append("CHAMP_6_HIGH_CADENCE_4TF")
                distinct_rosters.add("R0_DAY_TIME_ROUTER_PLUS_COIL")

            vc = len(member_profiles)
            rc = len(distinct_rosters)
            conf_cnt = len(confirming)

            passed_master = (
                (vc >= 4)
                or (vc == 3 and (rc >= 2 or (conf_cnt >= 11 and (side == "SELL" or tw_wr >= 75.0))))
                or (vc == 2 and "CHAMP_1_MAX_PROFIT" in member_profiles and "CHAMP_3_LOW_DD_ELITE" in member_profiles)
            )
            if not passed_master:
                continue

            sc = (vc, rc, best["tf_rank"], best["pb_prio"])
            if sc > winning_score:
                winning_score = sc
                winning_pack = (best, member_profiles, vc, conf_cnt, ker1h)

        if winning_pack is None:
            continue

        best, member_profiles, vc, conf_cnt, ker1h = winning_pack
        direc_str = "LONG" if side == "BUY" else "SHORT"
        regime_str = "TRENDING" if ker1h >= 0.18 else "SIDEWAYS"

        # route_final_master exact priority order & lifecycle mapping
        PRIO_HTF = ["CHAMP_1_MAX_PROFIT", "CHAMP_2_DAILY_100PCT_MEMORY", "CHAMP_5_MTF_DAILY_SNIPER", "CHAMP_3_LOW_DD_ELITE", "CHAMP_4_MTF_80WR_SNIPER", "CHAMP_6_HIGH_CADENCE_4TF"]
        PRIO_LOWDD = ["CHAMP_3_LOW_DD_ELITE", "CHAMP_5_MTF_DAILY_SNIPER", "CHAMP_2_DAILY_100PCT_MEMORY", "CHAMP_1_MAX_PROFIT", "CHAMP_4_MTF_80WR_SNIPER", "CHAMP_6_HIGH_CADENCE_4TF"]
        PRIO_MTP = ["CHAMP_2_DAILY_100PCT_MEMORY", "CHAMP_5_MTF_DAILY_SNIPER", "CHAMP_3_LOW_DD_ELITE", "CHAMP_4_MTF_80WR_SNIPER", "CHAMP_6_HIGH_CADENCE_4TF", "CHAMP_1_MAX_PROFIT"]

        if vc >= 5 and (direc_str == "LONG" or regime_str == "TRENDING" or best["tf"] == "15m"):
            prio_order = PRIO_HTF
        elif ctx["sess"] == "NEW_YORK" and "CHAMP_3_LOW_DD_ELITE" in member_profiles:
            prio_order = PRIO_LOWDD
        else:
            prio_order = PRIO_MTP

        chosen_from = next(p for p in prio_order if p in member_profiles)
        if chosen_from == "CHAMP_1_MAX_PROFIT":
            sl_mode = "FOUR_TIER_RR"
            partials_spec = [
                {"name": "TP1", "r": 1.80, "frac": 0.20, "stop_r": 0.35},
                {"name": "TP2", "r": 3.20, "frac": 0.20, "stop_r": 1.10},
            ]
            max_hold_btc = 600
        elif chosen_from == "CHAMP_2_DAILY_100PCT_MEMORY":
            sl_mode = "FOUR_TIER_SAFE"
            partials_spec = [
                {"name": "TP1", "r": 2.45, "frac": 0.20, "stop_r": 0.80},
            ]
            max_hold_btc = 600
        elif chosen_from in ("CHAMP_3_LOW_DD_ELITE", "CHAMP_5_MTF_DAILY_SNIPER"):
            sl_mode = "TF_SESS_NYCAP"
            partials_spec = [
                {"name": "TP1", "r": 2.85, "frac": 0.20, "stop_r": 0.90},
            ]
            max_hold_btc = 600
        else:
            sl_mode = "TF_SESS_V2"
            partials_spec = [
                {"name": "TP1", "r": 2.00, "frac": 0.20, "stop_r": 0.40},
                {"name": "TP2", "r": 3.40, "frac": 0.20, "stop_r": 1.20},
            ]
            max_hold_btc = 720

        sl_dist, trail_ref_dist, sl_tier = compute_btc_adaptive_sl_live(ctx, direc_str, best["tf"], best["orig_sl_dist"], sl_mode)
        sr_info = compute_sr_targets(c, trail_ref_dist, direc_str, ctx, max_wall_r=3.80)

        return {
            "symbol": "BTCUSD",
            "direction": direc_str,
            "tf": best["tf"],
            "setup_agent": best["orig_agent"],
            "initiator": best["initiator"],
            "orig_agent": best["orig_agent"],
            "playbook": best["playbook"],
            "chosen_from": chosen_from,
            "member_profiles": member_profiles,
            "david_twins_wr": tw_wr,
            "david_twins_pf": tw_pf,
            "vote_count": vc,
            "confirming_count": conf_cnt,
            "sl_dist": sl_dist,
            "exit_sd": trail_ref_dist,
            "sl_tier": sl_tier,
            "max_hold_mins": max_hold_btc,
            "partials_spec": partials_spec,
            "sr_info": sr_info,
        }

    return None


# ==============================================================================
# 3. ETHEREUM (ETHUSD) — MERGE_1_SUPER_CONFLUENCE_OR_15M (G3P + Wick Shield + Co-Fire)
# ==============================================================================
def evaluate_eth_signal(ctx: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Evaluates ETHUSD MERGE_1_SUPER_CONFLUENCE_OR_15M:
    - 11 ETH Specialists + 6 Pods + 4 Real Delta L2 Order Flow Agents
    - evaluate_16_agents_eth 3-Domain Confirmation
    - Embargoed G3P Top-1/Top-2 Day x Session Router + UTC Dead-Zone Shield (08-11 & 20-21 UTC)
    - 6-Champion Quorum (vote_count >= 3 or CHAMP_1 or CHAMP_4) + Adaptive Multi-SL & Maker Multi-TP
    """
    c, o, h, l = ctx["c"], ctx["o"], ctx["h"], ctx["l"]
    ema9, ema15, ema50, ema60, ema200, ema240, emad, emam = (
        ctx["ema9"], ctx["ema15"], ctx["ema50"], ctx["ema60"], ctx["ema200"], ctx["ema240"], ctx["emad"], ctx["emam"]
    )
    rsi5, vz, lw, uw = ctx["rsi5"], ctx["vz"], ctx["lw"], ctx["uw"]
    lw_rng, uw_rng = ctx["lw_rng"], ctx["uw_rng"]
    b_mss, s_mss = ctx["b_mss"], ctx["s_mss"]
    bull_disp, bear_disp = ctx["bull_disp"], ctx["bear_disp"]
    fib60_l, fib60_s = ctx["fib60_l"], ctx["fib60_s"]
    fib240_l, fib240_s = ctx["fib240_l"], ctx["fib240_s"]
    chop, adx, d5, d15 = ctx["chop"], ctx["adx"], ctx["d5"], ctx["d15"]
    poc60, rpos60, bpos240 = ctx["poc60"], ctx["rpos60"], ctx["bpos240"]
    sh20, sl20 = ctx["sh20"], ctx["sl20"]
    macd_up, macd_dn = ctx["macd_up"], ctx["macd_dn"]
    bull_fvg, bear_fvg = ctx["bull_fvg"], ctx["bear_fvg"]
    u_liq, l_liq = ctx["u_liq"], ctx["l_liq"]
    u_grab, l_grab = ctx["u_grab"], ctx["l_grab"]
    b_abs, s_abs = ctx["b_abs"], ctx["s_abs"]
    stop_b, stop_s = ctx["stop_b"], ctx["stop_s"]
    sb_win, kz_win = ctx["sb_win"], ctx["kz_win"]
    db_imb, l2_r5, vwap_z = ctx["db_imb"], ctx["l2_ratio"], ctx["vwap_z"]
    est_hr, utc_hr, mins, dow = ctx["est_hr"], ctx["utc_hr"], ctx["mins"], ctx["dow"]
    is_5m = (mins % 5) == 0
    is_15m = (mins % 15) == 0
    is_1h = (mins == 0)

    base_gate = (not ctx["news_lock"]) and (ctx["spread"] <= 0.75)
    rk_base = max(9.0, min(28.0, 1.25 * ctx["atr_5m"]))
    rm_l = (ctx["room_h240"] >= 1.05 * rk_base) or (ctx["room_h60"] >= 0.95 * rk_base)
    rm_s = (ctx["room_l240"] >= 1.05 * rk_base) or (ctx["room_l60"] >= 0.95 * rk_base)

    htf_bull = ((c > emam) and (ema200 > emad)) or ((c > emad) and (ema50 > ema200) and (chop < 55.0)) or ((c > ema200) and (ema15 > ema50) and (chop < 52.5) and (d5 > 0))
    htf_bear = ((c < emam) and (ema50 < ema200)) or ((c < emad) and (ema50 < ema200) and (chop < 55.5)) or ((c < ema200) and (ema15 < ema50) and (chop < 53.0) and (d5 < 0))

    sarah_l = (chop < 56.0) and (28 <= rsi5 <= 70) and rm_l
    sarah_s = (chop < 56.0) and (28 <= rsi5 <= 72) and rm_s
    disc_l = (fib240_l >= 0.45) or (fib60_l >= 0.50)
    prem_s = (fib240_s >= 0.45) or (fib60_s >= 0.50)
    htf_disc_l = (fib240_l >= 0.52) or (fib60_l >= 0.56)
    htf_prem_s = (fib240_s >= 0.52) or (fib60_s >= 0.56)

    gate_l = base_gate and htf_bull and sarah_l and (c > ema15) and disc_l
    gate_s = base_gate and htf_bear and sarah_s and (c < ema15) and prem_s
    gate_htf_l = base_gate and htf_bull and sarah_l and (c > ema15) and htf_disc_l
    gate_htf_s = base_gate and htf_bear and sarah_s and (c < ema15) and htf_prem_s
    macro_bull_1h = base_gate and (c > emam) and (ema200 > emad) and (c > ema15) and (chop < 55.0) and (rsi5 <= 68) and rm_l
    macro_bear_1h = base_gate and (c < emam) and (ema50 < ema200) and (c < ema15) and (rsi5 >= 30) and rm_s

    specialists = [
        ("1:ALEX", (macd_up or (rsi5 >= 42)) and ((c > ema9) or (d5 > 0)) and (vz >= 0.40), (macd_dn or (rsi5 <= 58)) and ((c < ema9) or (d5 < 0)) and (vz >= 0.40), (fib240_l >= 0.52) and (macd_up or (rsi5 >= 40) or (d5 > 0)), (fib240_s >= 0.52) and (macd_dn or (rsi5 <= 60) or (d5 < 0))),
        ("2:MAYA", ((lw >= 1.08) or b_mss or bull_disp) and (vz >= 0.40), ((uw >= 1.08) or s_mss or bear_disp) and (vz >= 0.40), (fib240_l >= 0.52) and ((lw >= 1.05) or b_mss or (d5 > 0)), (fib240_s >= 0.52) and ((uw >= 1.05) or s_mss or (d5 < 0))),
        ("3:MARCUS", (chop < 54.0) and ((rpos60 <= 0.68) or (fib240_l >= 0.48)) and ((lw >= 1.02) or b_mss or bull_disp or (d5 > 0)) and (vz >= 0.38), (chop < 54.5) and ((rpos60 >= 0.32) or (fib240_s >= 0.48)) and ((uw >= 1.02) or s_mss or bear_disp or (d5 < 0)) and (vz >= 0.38), (fib240_l >= 0.50) and (chop < 54.0) and ((rpos60 <= 0.62) or (d5 > 0)), (fib240_s >= 0.50) and (chop < 54.5) and ((rpos60 >= 0.38) or (d5 < 0))),
        ("4:NINA", (bull_fvg or (l <= sl20 * 1.0025) or (lw >= 1.12) or b_mss) and (vz >= 0.48), (bear_fvg or (h >= sh20 * 0.9975) or (uw >= 1.12) or s_mss) and (vz >= 0.48), (fib240_l >= 0.52) and (bull_fvg or (l <= sl20 * 1.003) or b_mss or (d5 > 0)), (fib240_s >= 0.52) and (bear_fvg or (h >= sh20 * 0.997) or s_mss or (d5 < 0))),
        ("5:MAX", ((rpos60 <= 0.62) or l_grab or (fib240_l >= 0.48)) and ((lw >= 1.05) or b_mss or (d5 > 0)) and (vz >= 0.50), ((rpos60 >= 0.38) or u_grab or (fib240_s >= 0.48)) and ((uw >= 1.05) or s_mss or (d5 < 0)) and (vz >= 0.50), (fib240_l >= 0.52) and ((rpos60 <= 0.55) or l_grab or (lw >= 1.05) or (d5 > 0)), (fib240_s >= 0.52) and ((rpos60 >= 0.45) or u_grab or (uw >= 1.05) or (d5 < 0))),
        ("6:SOPHIA", (kz_win or sb_win or (est_hr >= 18) or (est_hr <= 5)) and (adx >= 13.5) and (vz >= 0.36), (kz_win or sb_win or (est_hr >= 18) or (est_hr <= 5)) and (adx >= 13.5) and (vz >= 0.36), (fib240_l >= 0.52) and ((lw >= 1.04) or b_mss or (d5 > 0)), (fib240_s >= 0.52) and ((uw >= 1.04) or s_mss or (d5 < 0))),
        ("7:DEREK", ((fib240_l >= 0.50) or (fib60_l >= 0.54)) and (fib240_l <= 0.90) and (vz >= 0.42), ((fib240_s >= 0.50) or (fib60_s >= 0.54)) and (fib240_s <= 0.90) and (vz >= 0.42), (fib240_l >= 0.55) and (fib240_l <= 0.88) and ((lw >= 1.02) or (d5 > 0)), (fib240_s >= 0.55) and (fib240_s <= 0.88) and ((uw >= 1.02) or (d5 < 0))),
        ("8:ELENA", (c > ema9) and (b_mss or (lw >= 1.08)) and (vz >= 0.28), (c < ema9) and (s_mss or (uw >= 1.08)) and (vz >= 0.28), (fib240_l >= 0.52) and (c > ema9) and (b_mss or (lw >= 1.08) or (d5 > 0)), (fib240_s >= 0.52) and (c < ema9) and (s_mss or (uw >= 1.08) or (d5 < 0))),
        ("9:SAM", ((l_liq >= 32.0) or (u_liq >= 34.0) or l_grab) and (vz >= 0.46), ((u_liq >= 32.0) or (l_liq >= 34.0) or u_grab) and (vz >= 0.46), (fib240_l >= 0.50) and ((l_liq >= 33.0) or (u_liq >= 35.0) or l_grab) and (d5 > 0), (fib240_s >= 0.50) and ((u_liq >= 33.0) or (l_liq >= 35.0) or u_grab) and (d5 < 0)),
        ("10:OMAR", (((d5 > 0) and (d15 > 0)) or b_abs or (db_imb >= 0.04)) and (vz >= 0.50), (((d5 < 0) and (d15 < 0)) or s_abs or (db_imb <= -0.04)) and (vz >= 0.50), (fib240_l >= 0.52) and (((d5 > 0) and (d15 > 0)) or b_abs or (db_imb >= 0.04)), (fib240_s >= 0.52) and (((d5 < 0) and (d15 < 0)) or s_abs or (db_imb <= -0.04))),
        ("11:LIAM", (stop_b or (vz >= 0.65) or (vwap_z <= -1.2)) and (vz >= 0.55), (stop_s or (vz >= 0.65) or (vwap_z >= 1.2)) and (vz >= 0.55), (fib240_l >= 0.50) and (stop_b or (vz >= 0.38) or (c <= poc60)) and ((lw >= 1.05) or b_mss or (d5 > 0)), (fib240_s >= 0.50) and (stop_s or (vz >= 0.38) or (c >= poc60)) and ((uw >= 1.05) or s_mss or (d5 < 0))),
    ]

    raw_hits: List[Dict[str, Any]] = []
    spec_masks: Dict[str, Tuple[bool, bool]] = {}
    allow_1m = bool(ctx.get("allow_1m", True))
    spec_cds = ctx.get("specialist_cd_until") or {}
    cur_bar_ts = int(ctx.get("bar_ts", 0))

    for aid, tl, ts_cond, tl1h, ts1h in specialists:
        m1_l = bool(gate_l and tl)
        m1_s = bool(gate_s and ts_cond)
        spec_masks[aid] = (m1_l, m1_s)
        pb_ag, pb_st, pb_pr = PLAYBOOK_MAP[aid]
        for tf_lbl, tf_rk, f_l, f_s, sl_m in [
            ("1h", 4, is_1h and macro_bull_1h and tl1h, is_1h and macro_bear_1h and ts1h, 1.40),
            ("15m", 3, is_15m and gate_htf_l and tl, is_15m and gate_htf_s and ts_cond, 1.35),
            ("5m", 2, is_5m and gate_htf_l and tl, is_5m and gate_htf_s and ts_cond, 1.30),
            ("1m", 1, m1_l, m1_s, 1.25),
        ]:
            if tf_lbl == "1m" and not allow_1m:
                continue
            if cur_bar_ts and cur_bar_ts < int(spec_cds.get(f"{aid}|{tf_lbl}", 0)):
                continue
            raw_sl = max(9.0, min(28.0, sl_m * ctx["atr_5m"]))
            if f_l:
                raw_hits.append({"orig_agent": aid, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "BUY", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl})
            if f_s:
                raw_hits.append({"orig_agent": aid, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "SELL", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl})

    pod_specs = [
        ("POD_MARCUS_SOPHIA", "3:MARCUS", "6:SOPHIA"),
        ("POD_MAYA_SAM", "2:MAYA", "9:SAM"),
        ("POD_MAYA_LIAM", "2:MAYA", "11:LIAM"),
        ("POD_SOPHIA_LIAM", "6:SOPHIA", "11:LIAM"),
        ("POD_DEREK_OMAR", "7:DEREK", "10:OMAR"),
        ("POD_NINA_MARCUS", "4:NINA", "3:MARCUS"),
    ]
    for pod_name, ag_a, ag_b in pod_specs:
        p1_l = spec_masks[ag_a][0] and spec_masks[ag_b][0]
        p1_s = spec_masks[ag_a][1] and spec_masks[ag_b][1]
        pb_ag, pb_st, pb_pr = PLAYBOOK_MAP[pod_name]
        for tf_lbl, tf_rk, f_l, f_s, sl_m in [
            ("1h", 4, is_1h and p1_l, is_1h and p1_s, 1.40),
            ("15m", 3, is_15m and p1_l, is_15m and p1_s, 1.35),
            ("5m", 2, is_5m and p1_l, is_5m and p1_s, 1.30),
            ("1m", 1, p1_l, p1_s, 1.25),
        ]:
            if tf_lbl == "1m" and not allow_1m:
                continue
            if cur_bar_ts and cur_bar_ts < int(spec_cds.get(f"{pod_name}|{tf_lbl}", 0)):
                continue
            raw_sl = max(9.0, min(28.0, sl_m * ctx["atr_5m"]))
            if f_l:
                raw_hits.append({"orig_agent": pod_name, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "BUY", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl})
            if f_s:
                raw_hits.append({"orig_agent": pod_name, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "SELL", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl})

    has_live_l2 = bool(ctx.get("l2_ts", 0.0) > 0.0)
    eth_l2_vol_ok = (vz >= 0.55) if bool(ctx.get("from_live_1s", False)) else (has_live_l2 or (vz >= 0.55))
    l2_ok_l = base_gate and sarah_l and eth_l2_vol_ok
    l2_ok_s = base_gate and sarah_s and eth_l2_vol_ok
    l2_agents = [
        ("L2_DELTA_SWEEP_TRAP", l2_ok_l and disc_l and (l_grab or (l <= sl20 * 1.0015)) and ((c > sl20) or (lw >= 0.25)) and ((db_imb >= 0.05) or (l2_r5 >= 1.10)) and (d5 > 0), l2_ok_s and prem_s and (u_grab or (h >= sh20 * 0.9985)) and ((c < sh20) or (uw >= 0.25)) and ((db_imb <= -0.05) or (l2_r5 <= 0.90)) and (d5 < 0)),
        ("L2_CVD_DIVERGENCE_REV", l2_ok_l and htf_bull and ctx["cvd_div_bull"] and (rpos60 <= 0.42) and ((lw >= 0.22) or b_mss) and ((db_imb >= 0.02) or (d5 > 0)), l2_ok_s and htf_bear and ctx["cvd_div_bear"] and (rpos60 >= 0.58) and ((uw >= 0.22) or s_mss) and ((db_imb <= -0.02) or (d5 < 0))),
        ("L2_ABSORPTION_WALL_BOUNCE", l2_ok_l and htf_bull and disc_l and (b_abs or (l2_r5 >= 1.16) or (db_imb >= 0.10)) and (rpos60 <= 0.50) and (c > o) and (c > ema15) and rm_l, l2_ok_s and htf_bear and prem_s and (s_abs or (l2_r5 <= 0.86) or (db_imb <= -0.10)) and (rpos60 >= 0.50) and (c < o) and (c < ema15) and rm_s),
        ("L2_DELTA_DISPLACEMENT_MOM", l2_ok_l and htf_bull and (chop < 52.0) and (b_mss or bull_disp) and ((db_imb >= 0.08) or (l2_r5 >= 1.14)) and (d5 > 0) and (d15 > 0) and (vz >= 0.50), l2_ok_s and htf_bear and (chop < 52.0) and (s_mss or bear_disp) and ((db_imb <= -0.08) or (l2_r5 <= 0.88)) and (d5 < 0) and (d15 < 0) and (vz >= 0.50)),
    ]
    for l2_id, cond_l, cond_s in l2_agents:
        pb_ag, pb_st, pb_pr = PLAYBOOK_MAP[l2_id]
        for tf_lbl, tf_rk, f_l, f_s, sl_m in [
            ("1h", 4, is_1h and cond_l, is_1h and cond_s, 1.45),
            ("15m", 3, is_15m and cond_l, is_15m and cond_s, 1.35),
            ("5m", 2, is_5m and cond_l, is_5m and cond_s, 1.30),
        ]:
            if l2_id == "L2_DELTA_SWEEP_TRAP" and tf_lbl == "15m":
                continue
            if cur_bar_ts and cur_bar_ts < int(spec_cds.get(f"{l2_id}|{tf_lbl}", 0)):
                continue
            raw_sl = max(9.0, min(28.0, sl_m * ctx["atr_5m"]))
            if f_l:
                raw_hits.append({"orig_agent": l2_id, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "BUY", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl})
            if f_s:
                raw_hits.append({"orig_agent": l2_id, "initiator": pb_ag, "playbook": pb_st, "pb_prio": pb_pr, "direction": "SELL", "tf": tf_lbl, "tf_rank": tf_rk, "orig_sl_dist": raw_sl})

    if not raw_hits:
        return None

    # Embargoed Frozen 21-Slot G3P Top-1/Top-2 Router (evaluated across ALL co-firing candidates!)
    slot_key = f"{dow}|{ctx['sess']}"
    eth_router = FROZEN_MODELS.get("ETHUSD", {}).get("router", {})
    if slot_key in eth_router.get("top2", {}):
        top2_set = set(eth_router["top2"][slot_key])
        g3p_t1 = set(eth_router.get("top1_pf1", {}).get(slot_key, []))
        g3p_t2 = set(eth_router.get("top2_pf1", {}).get(slot_key, []))
    else:
        ds_slot = ETH_DAY_SESSION_ROUTER.get((dow, ctx["sess"]))
        top2_set = {ds_slot[0][0], ds_slot[1][0]} if ds_slot else set()
        g3p_t1 = {ds_slot[0][0]} if (ds_slot and ds_slot[0][1] >= 1.00) else set()
        g3p_t2 = {ag for ag, pf_v in (ds_slot or ()) if pf_v >= 1.00}

    for side in ("BUY", "SELL"):
        grp = [x for x in raw_hits if x["direction"] == side]
        if not grp:
            continue
        co_orig = list(dict.fromkeys(g["orig_agent"] for g in grp))
        co_fire_cnt = len(co_orig)

        def _eth_router_rank(item: Dict[str, Any]) -> Tuple[int, int, int, str]:
            ag = item["orig_agent"]
            r_rk = 3 if ag in g3p_t1 else (2 if ag in g3p_t2 else (1 if ag in top2_set else 0))
            return (-item["tf_rank"], -r_rk, -item["pb_prio"], ag)

        grp.sort(key=_eth_router_rank)
        tw_wr, tw_pf = query_david_memory("ETHUSD", ctx["david_vec"], side)
        deadzone_ok = utc_hr not in (8, 9, 10, 11, 20, 21)

        winning_pack = None
        winning_score = (-1, -1, -1, -1)

        for cand_item in grp:
            best = dict(cand_item)
            best["co_fire_count"] = co_fire_cnt

            # evaluate_16_agents_eth
            initiator = best["initiator"]
            ker1h, ter, bpos60 = ctx["ker_1h"], ctx["ter_ratio"], ctx["rpos60"]
            l2_max = ctx["l2_max"]
            vol_z, delta_z, rsi = ctx["vol_z_30"], ctx["delta_z"], ctx["rsi14"]
            atr = max(ctx["atr_1m"], 0.5)
            confirming = [initiator, "16:RYAN"]
            hard_vetoes = []
            dom_vol, dom_l2 = False, False

            if ker1h < 0.12 and ter < 3.0 and best["tf"] == "1m":
                hard_vetoes.append("1:MARCUS")
            elif (side == "BUY" and c >= ema60 * 0.998) or (side == "SELL" and c <= ema60 * 1.002):
                confirming.append("1:MARCUS")

            if side == "BUY" and bpos60 > 0.96 and ctx["roc_5m"] < 0.8 * atr:
                hard_vetoes.append("2:ARTHUR")
            elif side == "SELL" and bpos60 < 0.04 and ctx["roc_5m"] > -0.8 * atr:
                hard_vetoes.append("2:ARTHUR")
            else:
                confirming.append("2:ARTHUR")

            if ctx["news_lock"]:
                hard_vetoes.append("3:BEN")
            else:
                confirming.append("3:BEN")

            if (side == "BUY" and (ctx["roc_15m"] > 0 or ctx["cvd_div_bull"])) or (side == "SELL" and (ctx["roc_15m"] < 0 or ctx["cvd_div_bear"])):
                confirming.append("4:OWEN")
            if (side == "BUY" and (l <= ctx["sl20"] + 0.5 * atr or ctx["cvd_div_bull"])) or (side == "SELL" and (h >= ctx["sh20"] - 0.5 * atr or ctx["cvd_div_bear"])):
                if "5:LEO" not in confirming:
                    confirming.append("5:LEO")
            if (side == "BUY" and (ctx["bull_fvg"] or ctx["bos_bull"] or bpos240 <= 0.45)) or (side == "SELL" and (ctx["bear_fvg"] or ctx["bos_bear"] or bpos240 >= 0.55)):
                if "6:KAI" not in confirming:
                    confirming.append("6:KAI")
            if (side == "BUY" and bpos60 <= 0.35) or (side == "SELL" and bpos60 >= 0.65):
                if "7:NINA" not in confirming:
                    confirming.append("7:NINA")
            if (side == "BUY" and (ctx["bos_bull"] or ctx["roc_15m"] > 0)) or (side == "SELL" and (ctx["bos_bear"] or ctx["roc_15m"] < 0)):
                if "8:MAX" not in confirming:
                    confirming.append("8:MAX")
            if (side == "BUY" and (vwap_z <= -0.30 or lw_rng >= 0.25)) or (side == "SELL" and (vwap_z >= 0.30 or uw_rng >= 0.25)):
                if "9:ELENA" not in confirming:
                    confirming.append("9:ELENA")

            in_kz = not (14 <= est_hr <= 16)
            if in_kz:
                confirming.append("10:ZOE")

            if ctx["spread"] > 0.75:
                hard_vetoes.append("11:SAM")
            elif side == "BUY" and l2_r5 < 0.38 and db_imb < -0.25 and lw_rng < 0.25:
                hard_vetoes.append("11:SAM")
            elif side == "SELL" and l2_r5 > 2.20 and db_imb > 0.25 and uw_rng < 0.25:
                hard_vetoes.append("11:SAM")
            else:
                if side == "BUY" and (l2_r5 >= 0.78 or db_imb >= -0.05 or ctx["l2_abs_bull"] or l2_max >= 1.06 or lw_rng >= 0.16):
                    dom_l2 = True
                    if "11:SAM" not in confirming:
                        confirming.append("11:SAM")
                elif side == "SELL" and (l2_r5 <= 1.25 or db_imb <= 0.05 or ctx["l2_abs_bear"] or l2_max >= 1.06 or uw_rng >= 0.16):
                    dom_l2 = True
                    if "11:SAM" not in confirming:
                        confirming.append("11:SAM")

            if vol_z < -2.1:
                hard_vetoes.append("12:JACK")
            else:
                if side == "BUY" and (lw_rng >= 0.14 or delta_z >= -0.90 or db_imb >= -0.05 or vol_z >= -0.60 or c >= o):
                    dom_vol = True
                    confirming.append("12:JACK")
                elif side == "SELL" and (uw_rng >= 0.14 or delta_z <= 0.90 or db_imb <= 0.05 or vol_z >= -0.60 or c <= o):
                    dom_vol = True
                    confirming.append("12:JACK")

            if (side == "BUY" and rsi >= 85.0) or (side == "SELL" and rsi <= 15.0):
                hard_vetoes.append("13:CLARA")
            else:
                confirming.append("13:CLARA")

            if hard_vetoes or not (dom_vol and dom_l2):
                continue

            no_15m_sw = not (best["orig_agent"] == "L2_DELTA_SWEEP_TRAP" and best["tf"] == "15m")
            is_g3p_top1 = (best["orig_agent"] in g3p_t1) and no_15m_sw
            is_g3p_top2 = (best["orig_agent"] in g3p_t2) and no_15m_sw
            is_ds_top2 = best["orig_agent"] in top2_set
            is_ds_maya = best["orig_agent"] in ("2:MAYA", "L2_DELTA_SWEEP_TRAP")

            member_profiles: List[str] = []
            if is_g3p_top1 and deadzone_ok:
                member_profiles.extend(["CHAMP_1_MAX_PROFIT", "CHAMP_3_LOW_DD_ELITE"])
            if is_g3p_top2:
                member_profiles.append("CHAMP_2_DAILY_100PCT_MEMORY")
            if best["tf"] in ("5m", "15m", "1h") and is_g3p_top2 and best["co_fire_count"] >= 2:
                member_profiles.append("CHAMP_4_MTF_80WR_SNIPER")
            if is_g3p_top1:
                member_profiles.append("CHAMP_5_MTF_DAILY_SNIPER")
            if best["tf"] in ("5m", "15m", "1h") and (is_ds_top2 or is_ds_maya) and (tw_wr >= 55.0) and (tw_pf >= 1.25):
                member_profiles.append("CHAMP_6_HIGH_CADENCE_4TF")

            vc = len(member_profiles)
            passed_m1 = (utc_hr not in (10, 22)) and (
                (vc >= 3) or ("CHAMP_1_MAX_PROFIT" in member_profiles) or ("CHAMP_4_MTF_80WR_SNIPER" in member_profiles)
            )
            passed_m6 = (utc_hr not in (5, 13, 20, 22)) and (vc >= 1)
            if not (passed_m1 or passed_m6):
                continue

            c1_bonus = 2 if "CHAMP_1_MAX_PROFIT" in member_profiles else (1 if "CHAMP_4_MTF_80WR_SNIPER" in member_profiles else 0)
            sc = (1 if passed_m1 else 0, c1_bonus, vc, best["tf_rank"], best["pb_prio"])
            if sc > winning_score:
                winning_score = sc
                winning_pack = (best, member_profiles, vc, confirming, is_g3p_top1)

        if winning_pack is None:
            continue

        best, member_profiles, vc, confirming, is_g3p_top1 = winning_pack

        direc_str = "LONG" if side == "BUY" else "SHORT"
        is_long = direc_str == "LONG"
        raw_sl_d = best["orig_sl_dist"]
        sw12_d = (c - ctx["swing_12_low"]) if is_long else (ctx["swing_12_high"] - c)
        sw20_d = (c - ctx["swing_20_low"]) if is_long else (ctx["swing_20_high"] - c)

        def _eth_tiered_hybrid_sl() -> Tuple[float, str]:
            if is_g3p_top1:
                if "SWEEP" in best["orig_agent"] or "MAYA" in best["orig_agent"]:
                    return round(max(11.5, min(26.0, max(min(sw12_d + 2.5, raw_sl_d * 1.25), 11.5))), 2), "TOP1_SW12_SWEEP"
                if "ABSORPTION" in best["orig_agent"] or "CVD" in best["orig_agent"]:
                    return round(max(12.2, min(28.0, max(min(sw20_d + 2.0, raw_sl_d * 1.32), 12.2))), 2), "TOP1_SW20_WALL"
                return round(max(13.0, min(29.0, raw_sl_d * 1.38)), 2), "TOP1_MOM_ATR"
            return round(max(14.0, min(34.0, raw_sl_d * 1.45)), 2), "TOP2_BUFFER_ATR"

        # Exact prio_htf lifecycle precedence: CHAMP_1 -> CHAMP_3 -> CHAMP_4 -> CHAMP_5 -> CHAMP_2 -> CHAMP_6
        ETH_PRIO_HTF = [
            "CHAMP_1_MAX_PROFIT",
            "CHAMP_3_LOW_DD_ELITE",
            "CHAMP_4_MTF_80WR_SNIPER",
            "CHAMP_5_MTF_DAILY_SNIPER",
            "CHAMP_2_DAILY_100PCT_MEMORY",
            "CHAMP_6_HIGH_CADENCE_4TF",
        ]
        chosen_from = next(p for p in ETH_PRIO_HTF if p in member_profiles)
        eth_pre_sl_cut = False

        if chosen_from == "CHAMP_1_MAX_PROFIT":
            sl_dist = round(max(14.0, min(34.0, raw_sl_d * 1.45)), 2)
            sl_tier = "ETH_WICK_SHIELD_145X"
            partials_spec = []
        elif chosen_from == "CHAMP_3_LOW_DD_ELITE":
            cf = best["co_fire_count"]
            if cf >= 4:
                sl_dist = round(max(11.0, min(26.0, raw_sl_d * 1.15)), 2)
                sl_tier = f"COFIRE_{cf}AG_TIGHT"
            elif cf >= 2:
                sl_dist = round(max(12.2, min(28.0, raw_sl_d * 1.28)), 2)
                sl_tier = f"COFIRE_{cf}AG_MID"
            else:
                sl_dist = round(max(14.0, min(34.0, raw_sl_d * 1.45)), 2)
                sl_tier = "COFIRE_1AG_SAFE"
            partials_spec = [
                {"name": "TP1", "r": 1.60, "frac": 0.15, "stop_r": None},
                {"name": "TP2", "r": 3.00, "frac": 0.15, "stop_r": None},
            ]
        elif chosen_from == "CHAMP_4_MTF_80WR_SNIPER":
            sl_dist = round(max(14.0, min(34.0, raw_sl_d * 1.45)), 2)
            sl_tier = "G3P_PROBE_145X"
            partials_spec = []
            eth_pre_sl_cut = True
        elif chosen_from in ("CHAMP_5_MTF_DAILY_SNIPER", "CHAMP_2_DAILY_100PCT_MEMORY"):
            sl_dist, sl_tier = _eth_tiered_hybrid_sl()
            partials_spec = [
                {"name": "TP1", "r": 1.60, "frac": 0.15, "stop_r": None},
                {"name": "TP2", "r": 3.00, "frac": 0.15, "stop_r": None},
            ]
        else:
            sl_dist, sl_tier = _eth_tiered_hybrid_sl()
            partials_spec = [
                {"name": "TP1", "r": 2.20, "frac": 0.20, "stop_r": None},
            ]

        sr_info = compute_sr_targets(c, sl_dist, direc_str, ctx, max_wall_r=3.80)
        max_hold = 480

        return {
            "symbol": "ETHUSD",
            "direction": direc_str,
            "tf": best["tf"],
            "setup_agent": best["orig_agent"],
            "initiator": best["initiator"],
            "orig_agent": best["orig_agent"],
            "playbook": best["playbook"],
            "chosen_from": chosen_from,
            "member_profiles": member_profiles,
            "david_twins_wr": tw_wr,
            "david_twins_pf": tw_pf,
            "eth_pre_sl_cut": eth_pre_sl_cut,
            "vote_count": vc,
            "confirming_count": len(confirming),
            "sl_dist": sl_dist,
            "exit_sd": sl_dist,
            "sl_tier": sl_tier,
            "max_hold_mins": max_hold,
            "partials_spec": partials_spec,
            "sr_info": sr_info,
        }

    return None


# ==============================================================================
# PURE-STDLIB CYCLE-8 ALPHA HYBRID ENGINE (100% BACKTEST PARITY · 0 NUMPY/PANDAS)
# ==============================================================================
def _load_c8_ncp_models() -> Dict[str, Any]:
    if os.path.exists(C8_NCP_MODELS_PATH):
        try:
            with open(C8_NCP_MODELS_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict) and isinstance(data.get("pairs"), dict):
                print(f"[C8 NCP ML] Loaded c8_ncp_frozen_models.json ({list(data['pairs'].keys())})")
                return data["pairs"]
        except Exception as e:
            print(f"[C8 NCP ML NOTICE] Failed loading {C8_NCP_MODELS_PATH}: {e}")
    return {}


C8_NCP_MODELS: Dict[str, Any] = _load_c8_ncp_models()
C8_FAST_VEL_HRS = {0, 1, 2, 3, 6, 7, 8, 13, 14, 15, 16, 22, 23}
C8_DEAD_HRS_GOLD_BASE = {5, 11, 17, 18, 19, 20}


def _c8_ncp_predict_one(model_entry: Dict[str, Any], x_vec: List[float]) -> float:
    lr = model_entry["lr"]
    mu, sig, w = lr["mu"], lr["sigma"], lr["w"]
    z_lr = float(w[0])
    for j, xj in enumerate(x_vec):
        z_lr += float(w[j + 1]) * ((xj - float(mu[j])) / max(float(sig[j]), 1e-9))
    z_lr = max(-30.0, min(30.0, z_lr))
    p_lr = 1.0 / (1.0 + math.exp(-z_lr))

    gb = model_entry["gb"]
    f_gb = float(gb["f0"])
    for st in gb["stumps"]:
        f_gb += float(st[2]) if x_vec[int(st[0])] <= float(st[1]) else float(st[3])
    f_gb = max(-30.0, min(30.0, f_gb))
    p_gb = 1.0 / (1.0 + math.exp(-f_gb))
    return 0.5 * p_lr + 0.5 * p_gb


def _c8_build_completed_tf_bars(symbol: str, tf_key: str, tf_sec: int, bar_close_ts: int, max_keep: int = 520) -> List[Dict[str, Any]]:
    """
    Builds strictly completed (`bucket_open + tf_sec <= bar_close_ts`) right-labeled candles
    by combining seeded HTF history (`m.seed_tf_bars[tf_key]`) with live `m.bars_1m`.
    """
    m = HUB.markets[symbol]
    buckets: Dict[int, Dict[str, Any]] = {}
    seed_list = m.seed_tf_bars.get(tf_key, [])

    # 1. Seeded / Cached HTF warmup bars first
    last_seed_open = -1
    for sb in seed_list:
        b_open = (int(sb["time"]) // tf_sec) * tf_sec
        if b_open + tf_sec <= bar_close_ts:
            if b_open > last_seed_open:
                last_seed_open = b_open
            buckets[b_open] = {
                "open_ts": b_open,
                "close_ts": b_open + tf_sec,
                "last_1m_ts": int(sb.get("last_1m_ts", b_open + tf_sec - 60)),
                "open": float(sb["open"]),
                "high": float(sb["high"]),
                "low": float(sb["low"]),
                "close": float(sb["close"]),
                "volume": float(sb.get("volume", 1.0)),
                "sp": float(sb.get("sp", PAIR_SPECS[symbol]["default_spread"])),
            }

    # 2. Overlay exact 1m aggregation for buckets >= `last_seed_open` (or full `bars_1m` if unseeded)
    if m.bars_1m:
        if last_seed_open > 0 and len(buckets) >= 10:
            tail_rev: List[Dict[str, Any]] = []
            for b in reversed(m.bars_1m):
                t_b = int(b.get("time", 0))
                if t_b < last_seed_open:
                    break
                if (not b.get("is_fallback")) and (t_b + 60 <= bar_close_ts):
                    tail_rev.append(b)
            tail_rev.reverse()
            bars_1m = tail_rev
        else:
            bars_1m = [b for b in m.bars_1m if (not b.get("is_fallback")) and int(b.get("time", 0)) + 60 <= bar_close_ts]
    else:
        bars_1m = []

    if bars_1m:
        first_1m_ts = int(bars_1m[0]["time"])
        first_complete_open = ((first_1m_ts + tf_sec - 1) // tf_sec) * tf_sec
        if first_1m_ts % tf_sec == 0:
            first_complete_open = first_1m_ts
        agg_1m: Dict[int, Dict[str, Any]] = {}
        sp_map = m.bar_l2_map
        def_sp = float(PAIR_SPECS[symbol]["default_spread"])
        for b in bars_1m:
            t1 = int(b["time"])
            b_open = (t1 // tf_sec) * tf_sec
            if b_open < first_complete_open or (b_open + tf_sec) > bar_close_ts:
                continue
            sp_v = float(b.get("sp", sp_map.get(t1, {}).get("spread", def_sp)))
            o1, h1, l1, c1, v1 = float(b["open"]), float(b["high"]), float(b["low"]), float(b["close"]), float(b.get("volume", 1.0))
            cur = agg_1m.get(b_open)
            if cur is None:
                agg_1m[b_open] = {
                    "open_ts": b_open, "close_ts": b_open + tf_sec, "last_1m_ts": t1,
                    "open": o1, "high": h1, "low": l1, "close": c1, "volume": v1, "_sps": [sp_v],
                }
            else:
                if h1 > cur["high"]:
                    cur["high"] = h1
                if l1 < cur["low"]:
                    cur["low"] = l1
                cur["close"] = c1
                cur["volume"] += v1
                cur["last_1m_ts"] = t1
                cur["_sps"].append(sp_v)
        for b_open, row in agg_1m.items():
            sps = sorted(row.pop("_sps"))
            mid_i = len(sps) // 2
            row["sp"] = sps[mid_i] if (len(sps) % 2 == 1) else 0.5 * (sps[mid_i - 1] + sps[mid_i])
            buckets[b_open] = row

    all_keys = sorted(buckets.keys())
    # Roll completed buckets back into `m.seed_tf_bars[tf_key]` so multi-month 24/7 VPS uptime
    # beyond `bars_1m` deque's 24,000-minute window never creates a gap in 1D/4H/1H/30m/15m history!
    seed_cap = 1500
    seed_keys = all_keys[-seed_cap:] if len(all_keys) > seed_cap else all_keys
    m.seed_tf_bars[tf_key] = [
        {
            "time": buckets[k]["open_ts"],
            "last_1m_ts": buckets[k]["last_1m_ts"],
            "open": buckets[k]["open"],
            "high": buckets[k]["high"],
            "low": buckets[k]["low"],
            "close": buckets[k]["close"],
            "volume": buckets[k]["volume"],
            "sp": buckets[k]["sp"],
        }
        for k in seed_keys
    ]

    keys = all_keys[-max_keep:] if len(all_keys) > max_keep else all_keys
    return [buckets[k] for k in keys]


def _c8_ewm_span(vals: List[float], span: int) -> List[float]:
    if not vals:
        return []
    alpha = 2.0 / (span + 1.0)
    out = [vals[0]]
    for x in vals[1:]:
        out.append(alpha * x + (1.0 - alpha) * out[-1])
    return out


def _c8_ewm_alpha(vals: List[float], alpha: float) -> List[float]:
    if not vals:
        return []
    out = [vals[0]]
    for x in vals[1:]:
        out.append(alpha * x + (1.0 - alpha) * out[-1])
    return out


def _c8_rolling_mean(vals: List[float], window: int) -> List[float]:
    n = len(vals)
    if n == 0:
        return []
    out: List[float] = []
    s = 0.0
    for i, x in enumerate(vals):
        s += x
        if i >= window:
            s -= vals[i - window]
            out.append(s / float(window))
        else:
            out.append(s / float(i + 1))
    return out


def _c8_compute_htf_bias_series(symbol: str, htf_lbl: str, bars_htf: List[Dict[str, Any]]) -> List[Tuple[int, bool, bool, float, float]]:
    """Returns list of `(close_ts, bull, bear, aux1, aux2)` matching each pair's exact cache HTF definition."""
    if not bars_htf:
        return []
    closes = [b["close"] for b in bars_htf]
    e9 = _c8_ewm_span(closes, 9)
    e10 = _c8_ewm_span(closes, 10)
    e20 = _c8_ewm_span(closes, 20)
    e50 = _c8_ewm_span(closes, 50)
    out: List[Tuple[int, bool, bool, float, float]] = []
    for i, b in enumerate(bars_htf):
        ch = closes[i]
        if symbol == "XAUTUSD":
            if htf_lbl in ("1h", "4h"):
                bull = (ch > e20[i]) and (e20[i] >= e50[i])
                bear = (ch < e20[i]) and (e20[i] <= e50[i])
                out.append((int(b["close_ts"]), bull, bear, float(b["high"]), float(b["low"])))
            else:
                bull = (ch > e10[i]) and (e10[i] >= e20[i])
                bear = (ch < e10[i]) and (e10[i] <= e20[i])
                out.append((int(b["close_ts"]), bull, bear, float(e10[i]), float(e20[i])))
        elif symbol == "BTCUSD":
            bull = (ch > e10[i]) and (e10[i] >= e20[i])
            bear = (ch < e10[i]) and (e10[i] <= e20[i])
            out.append((int(b["close_ts"]), bull, bear, float(b["high"]), float(b["low"])))
        else:
            bull = (e9[i] > e20[i]) and (ch > e20[i])
            bear = (e9[i] < e20[i]) and (ch < e20[i])
            out.append((int(b["close_ts"]), bull, bear, float(b["high"]), float(b["low"])))
    return out


def _c8_lookup_htf(htf_list: List[Tuple[int, bool, bool, float, float]], close_ts: int) -> Tuple[bool, bool]:
    lo, hi, ans = 0, len(htf_list) - 1, -1
    while lo <= hi:
        mid = (lo + hi) // 2
        if htf_list[mid][0] <= close_ts:
            ans = mid
            lo = mid + 1
        else:
            hi = mid - 1
    if ans < 0:
        return False, False
    return htf_list[ans][1], htf_list[ans][2]


def _c8_lookup_htf_full(htf_list: List[Tuple[int, bool, bool, float, float]], close_ts: int) -> Optional[Tuple[int, bool, bool, float, float]]:
    lo, hi, ans = 0, len(htf_list) - 1, -1
    while lo <= hi:
        mid = (lo + hi) // 2
        if htf_list[mid][0] <= close_ts:
            ans = mid
            lo = mid + 1
        else:
            hi = mid - 1
    return htf_list[ans] if ans >= 0 else None


def _c8_lookup_prev_day_hl(d_bars: List[Dict[str, Any]], cur_bar_1m_ts: int) -> Tuple[float, float]:
    """Returns strictly causal Previous-Day High/Low (latest completed UTC day strictly <= cur_day_start)."""
    cur_day_start = (cur_bar_1m_ts // 86400) * 86400
    best_h, best_l = math.nan, math.nan
    for b in d_bars:
        if int(b["close_ts"]) <= cur_day_start:
            best_h, best_l = float(b["high"]), float(b["low"])
        else:
            break
    return best_h, best_l


def _c8_compute_tf_pack(
    symbol: str,
    bars_tf: List[Dict[str, Any]],
    h1_bias: List[Tuple[int, bool, bool, float, float]],
    h4_bias: List[Tuple[int, bool, bool, float, float]],
    d_bias: List[Tuple[int, bool, bool, float, float]],
    d_bars: List[Dict[str, Any]],
) -> Dict[str, Any]:
    n = len(bars_tf)
    if n < 25:
        return {}
    o = [b["open"] for b in bars_tf]
    h = [b["high"] for b in bars_tf]
    l = [b["low"] for b in bars_tf]
    c = [b["close"] for b in bars_tf]
    v = [b["volume"] for b in bars_tf]
    sp = [b["sp"] for b in bars_tf]
    close_ts = [int(b["close_ts"]) for b in bars_tf]
    last_1m_ts = [int(b["last_1m_ts"]) for b in bars_tf]

    ema9 = _c8_ewm_span(c, 9)
    ema20 = _c8_ewm_span(c, 20)
    ema50 = _c8_ewm_span(c, 50)
    ema200 = _c8_ewm_span(c, 200)

    # Wilder ATR(14), ADX(14), CHOP(14), RSI(14)
    tr, pdm, mdm, gains, losses = [], [], [], [], []
    for i in range(n):
        pc = c[i - 1] if i > 0 else c[0]
        ph = h[i - 1] if i > 0 else h[0]
        pl = l[i - 1] if i > 0 else l[0]
        tr.append(max(h[i] - l[i], abs(h[i] - pc), abs(l[i] - pc)))
        up = h[i] - ph
        dn = pl - l[i]
        pdm.append(up if (up > dn and up > 0.0) else 0.0)
        mdm.append(dn if (dn > up and dn > 0.0) else 0.0)
        dc = c[i] - pc
        gains.append(dc if dc > 0.0 else 0.0)
        losses.append(-dc if dc < 0.0 else 0.0)

    a14 = 1.0 / 14.0
    is_gold = (symbol == "XAUTUSD")
    is_btc = (symbol == "BTCUSD")

    # Exact per-asset ATR(14) & ADX(14) matching verified Cycle-8 backtest caches (`0.00000` diff):
    #   - ETHUSD: Wilder EWM(alpha=1/14) for both ATR & ADX
    #   - XAUTUSD: 14-bar Simple Rolling Mean for both ATR & ADX
    #   - BTCUSD: 14-bar Simple Rolling Mean for ATR; Wilder EWM(alpha=1/14) for ADX
    if is_gold or is_btc:
        atr = _c8_rolling_mean(tr, 14)
    else:
        atr = _c8_ewm_alpha(tr, a14)

    if is_gold:
        sm_pdm = _c8_rolling_mean(pdm, 14)
        sm_mdm = _c8_rolling_mean(mdm, 14)
        dx = []
        for i in range(n):
            at_i = max(atr[i], 1e-6)
            pdi = 100.0 * sm_pdm[i] / at_i
            mdi = 100.0 * sm_mdm[i] / at_i
            denom = (pdi + mdi) if (pdi + mdi) > 0.0 else 1.0
            dx.append(100.0 * abs(pdi - mdi) / denom)
        adx = _c8_rolling_mean(dx, 14)
    else:
        atr_w = _c8_ewm_alpha(tr, a14) if is_btc else atr
        sm_pdm = _c8_ewm_alpha(pdm, a14)
        sm_mdm = _c8_ewm_alpha(mdm, a14)
        dx = []
        for i in range(n):
            at_i = max(atr_w[i], 1e-9)
            pdi = 100.0 * sm_pdm[i] / at_i
            mdi = 100.0 * sm_mdm[i] / at_i
            dx.append(100.0 * abs(pdi - mdi) / max(pdi + mdi, 1e-9))
        adx = _c8_ewm_alpha(dx, a14)

    ag = _c8_ewm_alpha(gains, a14)
    al = _c8_ewm_alpha(losses, a14)
    rsi = [100.0 - (100.0 / (1.0 + ag[i] / max(al[i], 1e-9))) for i in range(n)]

    tail_start = max(0, n - 110)
    if tail_start > 0:
        chop = [50.0] * tail_start
        vz = [0.0] * tail_start
        rng = [1.0] * tail_start
        body = [0.0] * tail_start
        b_rat = [0.0] * tail_start
        uw_pct = [0.0] * tail_start
        lw_pct = [0.0] * tail_start
        uw_rat = [0.0] * tail_start
        lw_rat = [0.0] * tail_start
        sh10 = [h[0]] * tail_start
        sl10 = [l[0]] * tail_start
        sh20 = [h[0]] * tail_start
        sl20 = [l[0]] * tail_start
        sh40 = [h[0]] * tail_start
        sl40 = [l[0]] * tail_start
        sw4_l = [l[0]] * tail_start
        sw4_h = [h[0]] * tail_start
        er20 = [0.25] * tail_start
        rpos40 = [0.5] * tail_start
        d_bull = [False] * tail_start
        d_bear = [False] * tail_start
        h4_bull = [False] * tail_start
        h4_bear = [False] * tail_start
        h1_bull = [False] * tail_start
        h1_bear = [False] * tail_start
        pdh_dist = [0.0] * tail_start
        pdl_dist = [0.0] * tail_start
        utc_hr = [0] * tail_start
        mins = [0] * tail_start
        dow = [0] * tail_start
    else:
        chop, vz, rng, body, b_rat, uw_pct, lw_pct, uw_rat, lw_rat = [], [], [], [], [], [], [], [], []
        sh10, sl10, sh20, sl20, sh40, sl40, sw4_l, sw4_h, er20, rpos40 = [], [], [], [], [], [], [], [], [], []
        d_bull, d_bear, h4_bull, h4_bear, h1_bull, h1_bear = [], [], [], [], [], []
        pdh_dist, pdl_dist, utc_hr, mins, dow = [], [], [], [], []
    log14 = math.log10(14.0)

    for i in range(tail_start, n):
        i14 = max(0, i - 13)
        s_tr = sum(tr[i14:i + 1])
        hh14 = max(h[i14:i + 1])
        ll14 = min(l[i14:i + 1])
        ch_v = 100.0 * math.log10(max(s_tr / max(hh14 - ll14, 1e-6), 1.0001)) / log14
        chop.append(max(15.0, min(85.0, ch_v)))

        v_win = 30 if (is_gold or is_btc) else 40
        v_min_p = 5 if (is_gold or is_btc) else 10
        iv0 = max(0, i - (v_win - 1))
        vw = v[iv0:i + 1]
        if len(vw) >= v_min_p:
            v_mu = sum(vw) / len(vw)
            raw_sd = _sample_std(vw, v_mu)
            v_sd = (1.0 if raw_sd == 0.0 else raw_sd) if is_gold else max(raw_sd, 1e-6)
            vz.append((v[i] - v_mu) / v_sd)
        else:
            vz.append(0.0)

        min_rg = 0.05 if is_gold else (0.50 if is_btc else 1e-6)
        rg = max(h[i] - l[i], min_rg)
        bd = abs(c[i] - o[i])
        uw = h[i] - max(o[i], c[i])
        lw = min(o[i], c[i]) - l[i]
        rng.append(rg); body.append(bd); b_rat.append(bd / rg)
        uw_p_i = uw / rg
        lw_p_i = lw / rg
        uw_pct.append(uw_p_i); lw_pct.append(lw_p_i)
        if is_btc:
            uw_rat.append(uw_p_i); lw_rat.append(lw_p_i)
        elif is_gold:
            uw_rat.append(uw / max(bd, 0.05)); lw_rat.append(lw / max(bd, 0.05))
        else:
            uw_rat.append(uw / max(bd, 0.05 * rg)); lw_rat.append(lw / max(bd, 0.05 * rg))

        if i == 0:
            sh10.append(h[0]); sl10.append(l[0])
            sh20.append(h[0]); sl20.append(l[0])
            sh40.append(h[0]); sl40.append(l[0])
        else:
            sh10.append(max(h[max(0, i - 10):i])); sl10.append(min(l[max(0, i - 10):i]))
            sh20.append(max(h[max(0, i - 20):i])); sl20.append(min(l[max(0, i - 20):i]))
            sh40.append(max(h[max(0, i - 40):i])); sl40.append(min(l[max(0, i - 40):i]))

        sw4_l.append(min(l[max(0, i - 3):i + 1]))
        sw4_h.append(max(h[max(0, i - 3):i + 1]))

        if i < 20:
            er20.append(0.30 if is_gold else 0.25)
        else:
            step_sum = sum(abs(c[j] - c[j - 1]) for j in range(i - 19, i + 1))
            er20.append(max(0.0, min(1.0, abs(c[i] - c[i - 20]) / max(step_sum, 1e-6))))

        if is_gold:
            rpos40.append(max(0.0, min(1.0, (c[i] - sl40[-1]) / max(sh40[-1] - sl40[-1], 1.0))))
        else:
            hh40 = max(h[max(0, i - 39):i + 1])
            ll40 = min(l[max(0, i - 39):i + 1])
            rpos40.append(max(0.0, min(1.0, (c[i] - ll40) / max(hh40 - ll40, 1e-6))))

        t_htf_q = last_1m_ts[i] if is_btc else close_ts[i]
        hb, hr = _c8_lookup_htf(h1_bias, t_htf_q)
        h4b, h4r = _c8_lookup_htf(h4_bias, t_htf_q)
        if is_gold:
            d_row = _c8_lookup_htf_full(d_bias, close_ts[i])
            if d_row is not None:
                de10, de20 = d_row[3], d_row[4]
                db = (c[i] > de10) and (de10 >= de20)
                dr = (c[i] < de10) and (de10 <= de20)
            else:
                db, dr = False, False
        else:
            db, dr = _c8_lookup_htf(d_bias, t_htf_q)
        h1_bull.append(hb); h1_bear.append(hr)
        h4_bull.append(h4b); h4_bear.append(h4r)
        d_bull.append(db); d_bear.append(dr)

        pdh_v, pdl_v = _c8_lookup_prev_day_hl(d_bars, last_1m_ts[i])
        pdh_eff = sh40[-1] if math.isnan(pdh_v) else pdh_v
        pdl_eff = sl40[-1] if math.isnan(pdl_v) else pdl_v
        if is_gold or is_btc:
            pdh_dist.append(pdh_eff - c[i])
            pdl_dist.append(c[i] - pdl_eff)
        else:
            pdh_dist.append(max(0.0, pdh_eff - c[i]))
            pdl_dist.append(max(0.0, c[i] - pdl_eff))

        dt_u = datetime.fromtimestamp(close_ts[i] if is_gold else last_1m_ts[i], tz=timezone.utc)
        utc_hr.append(dt_u.hour)
        mins.append(dt_u.minute)
        dow.append(dt_u.weekday())

    return {
        "n": n, "o": o, "h": h, "l": l, "c": c, "v": v, "sp": sp,
        "close_ts": close_ts, "last_1m_ts": last_1m_ts,
        "ema9": ema9, "ema20": ema20, "ema50": ema50, "ema200": ema200,
        "atr": atr, "adx": adx, "chop": chop, "rsi": rsi, "vz": vz,
        "rng": rng, "body": body, "b_rat": b_rat, "uw_pct": uw_pct, "lw_pct": lw_pct,
        "uw_rat": uw_rat, "lw_rat": lw_rat,
        "sh10": sh10, "sl10": sl10, "sh20": sh20, "sl20": sl20, "sh40": sh40, "sl40": sl40,
        "res": sh40, "sup": sl40, "sw4_l": sw4_l, "sw4_h": sw4_h,
        "er20": er20, "rpos40": rpos40,
        "d_bull": d_bull, "d_bear": d_bear, "h4_bull": h4_bull, "h4_bear": h4_bear,
        "h1_bull": h1_bull, "h1_bear": h1_bear,
        "pdh_dist": pdh_dist, "pdl_dist": pdl_dist,
        "utc_hr": utc_hr, "mins": mins, "dow": dow,
    }


def _c8_ncp_feat_vec(T: Dict[str, Any], k: int) -> List[float]:
    c = T["c"]
    o_k, h_k, l_k, c_k = T["o"][k], T["h"][k], T["l"][k], c[k]
    atr_k = max(T["atr"][k], 0.2)
    rng_k = max(T["rng"][k], 0.05)
    body_k = T["body"][k]
    w20 = c[max(0, k - 19):k + 1]
    if len(w20) >= 5:
        ma20 = sum(w20) / len(w20)
        sd20 = max(_sample_std(w20, ma20), 0.2)
        z20 = max(-4.0, min(4.0, (c_k - ma20) / sd20))
    else:
        z20 = 0.0
    ret1 = max(-4.0, min(4.0, (c_k - c[k - 1]) / atr_k)) if k >= 1 else 0.0
    ret3 = max(-5.0, min(5.0, (c_k - c[k - 3]) / atr_k)) if k >= 3 else 0.0
    hr_rad = 2.0 * math.pi * float(T["utc_hr"][k]) / 24.0
    return [
        (c_k - o_k) / rng_k,
        (c_k - l_k) / rng_k,
        T["lw_pct"][k] - T["uw_pct"][k],
        max(0.0, min(4.0, rng_k / atr_k)),
        max(0.0, min(3.0, body_k / atr_k)),
        ret1,
        ret3,
        (T["rsi"][k] - 50.0) / 25.0,
        z20,
        T["rpos40"][k] - 0.5,
        max(-3.0, min(3.0, (T["ema9"][k] - T["ema20"][k]) / atr_k)),
        max(-4.0, min(4.0, (T["ema20"][k] - T["ema50"][k]) / atr_k)),
        max(-6.0, min(6.0, (c_k - T["ema200"][k]) / atr_k)),
        T["adx"][k] / 50.0,
        (T["chop"][k] - 50.0) / 25.0,
        T["er20"][k],
        max(-3.0, min(4.0, T["vz"][k])),
        (1.0 if T["h1_bull"][k] else 0.0) - (1.0 if T["h1_bear"][k] else 0.0),
        (1.0 if T["h4_bull"][k] else 0.0) - (1.0 if T["h4_bear"][k] else 0.0),
        (1.0 if T["d_bull"][k] else 0.0) - (1.0 if T["d_bear"][k] else 0.0),
        math.sin(hr_rad),
        math.cos(hr_rad),
    ]


def _c8_score_p_align(symbol: str, tf_name: str, direction: str, tf15: Dict[str, Any], tf30: Dict[str, Any]) -> float:
    m_sym = C8_NCP_MODELS.get(symbol)
    if not m_sym or not tf15 or not tf30:
        return 0.50
    x15 = _c8_ncp_feat_vec(tf15, tf15["n"] - 1)
    x30 = _c8_ncp_feat_vec(tf30, tf30["n"] - 1)
    p15_1 = _c8_ncp_predict_one(m_sym["15m"]["y_1bar"], x15)
    p15_3 = _c8_ncp_predict_one(m_sym["15m"]["y_3bar"], x15)
    p30_1 = _c8_ncp_predict_one(m_sym["30m"]["y_1bar"], x30)
    p30_3 = _c8_ncp_predict_one(m_sym["30m"]["y_3bar"], x30)
    p_up = 0.50 * (p15_3 if tf_name == "15m" else p30_3) + 0.25 * (p15_1 if tf_name == "15m" else p30_1) + 0.25 * p30_3
    return float(p_up if direction == "LONG" else (1.0 - p_up))


def _c8_classify_3regime(c: Dict[str, Any]) -> str:
    if (c["er20"] >= 0.34 or c["vz"] >= 1.15 or c.get("is_squeeze_bo", False)) and (c["utc_hr"] in C8_FAST_VEL_HRS) and (c["adx"] >= 20.0):
        return "FAST_VELOCITY"
    if c["adx"] >= 22.0 and c["chop"] <= 52.0:
        return "TREND_PULLBACK"
    return "SIDEWAYS_RANGE"


def _c8_gold_g6_gatekeeper(t: Dict[str, Any]) -> Tuple[str, float, List[str]]:
    is_l = t["direction"] == "LONG"
    if t["tf"] == "5m" or t["dow"] == 6 or t["utc_hr"] in (5, 11, 17, 18, 19, 20):
        return "SKIP", 0.0, []
    if (is_l and t["ema200_dist"] < -3.0) or ((not is_l) and t["ema200_dist"] > 3.0) or (is_l and t["rsi"] >= 68.0):
        return "SKIP", 0.0, []
    if (t["rng_atr"] > 1.75) or (t["body_atr"] > 0.95 and abs(t["ema20_dist"]) > 1.5) or (t["utc_hr"] == 6 and t["arch"] == "PA2_TREND_PB"):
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
    elif t["arch"] == "PA5_COIL_BO" and t["tf"] == "30m":
        w_4h = (is_l and t["h4_bull"]) or ((not is_l) and t["h4_bear"])
        c_1d = (is_l and t["d_bear"]) or ((not is_l) and t["d_bull"])
        if w_4h and (not c_1d) and t["close_loc"] >= 0.56 and t["rng_atr"] >= 0.55:
            qual = True
    elif t["arch"] == "PA3_BOS_DISP" and t["tf"] == "1h" and (not is_l):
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
    score = 2.0 * v_leo + 2.0 * v_elena + 2.0 * v_zoe + 1.0 * v_lucas + 1.0 * v_jack + 1.0 * v_marcus + 1.0 * v_atlas + 0.5 * v_kai + 2.0 * s25_rej + 3.5
    if t["utc_hr"] in (9, 10, 12) and not is_rec:
        return "SKIP", score, []
    dec = "EXECUTE" if (score >= 8.5 and not is_rec) else "SCALP_ONLY"
    return dec, round(score, 2), ["26:EXHAUST_CAP", "27:ASYM_GOLD", "29:LUNCH_VETO"]


def _c8_is_l2_hostile_live(symbol: str, direction: str, ctx: Dict[str, Any]) -> bool:
    m = HUB.markets[symbol]
    has_l2 = bool(ctx.get("from_live_1s") or (m.l2_depth.get("timestamp", 0.0) > 0 and m.l2_depth.get("bids")))
    if not has_l2:
        return False
    is_l = direction == "LONG"
    rat = float(ctx.get("l2_ratio", 1.0))
    bw = float(m.l2_depth.get("max_bid_wall_10", 0.0))
    aw = float(m.l2_depth.get("max_ask_wall_10", 0.0))
    d5 = float(ctx.get("d5", 0.0))
    d15 = float(ctx.get("d15", 0.0))
    if is_l and ((rat < 0.72 and d15 <= 0.0) or (aw > 0.0 and bw > 0.0 and aw > 2.5 * max(bw, 1e-6) and d5 < 0.0)):
        return True
    if (not is_l) and ((rat > 1.40 and d15 >= 0.0) or (bw > 0.0 and aw > 0.0 and bw > 2.5 * max(aw, 1e-6) and d5 > 0.0)):
        return True
    return False


def _c8_scan_crypto_raw_tail(symbol: str, tf_packs: Dict[str, Dict[str, Any]], d_bars: List[Dict[str, Any]], b4_bars: List[Dict[str, Any]], bar_close_ts: int) -> List[Dict[str, Any]]:
    """Reconstructs exact tail bar-cooldowns (`last_by_arch`) and returns raw candidates firing AT `bar_close_ts`."""
    is_eth = (symbol == "ETHUSD")
    target_1m_ts = bar_close_ts - 60
    emitted_recent: List[Tuple[int, str, str]] = []
    at_target: List[Dict[str, Any]] = []

    for tf_name, min_cd in [("15m", 4), ("30m", 3), ("1h", 2)]:
        T = tf_packs.get(tf_name)
        if not T or T["n"] < 52:
            continue
        n = T["n"]
        start_k = max(50, n - 85)
        last_by_arch: Dict[str, int] = {}
        o, h, l, c, sp = T["o"], T["h"], T["l"], T["c"], T["sp"]
        e9, e20, e50, e200 = T["ema9"], T["ema20"], T["ema50"], T["ema200"]
        atr, adx, chop, rsi, vz = T["atr"], T["adx"], T["chop"], T["rsi"], T["vz"]
        b_rat, uw_r, lw_r, uw_p, lw_p = T["b_rat"], T["uw_rat"], T["lw_rat"], T["uw_pct"], T["lw_pct"]
        sh10, sl10, sh20, sl20 = T["sh10"], T["sl10"], T["sh20"], T["sl20"]
        sw4_l, sw4_h, er20, rpos40 = T["sw4_l"], T["sw4_h"], T["er20"], T["rpos40"]

        for k in range(start_k, n):
            i1_ts = T["last_1m_ts"][k]
            bull_bar, bear_bar = c[k] > o[k], c[k] < o[k]
            eng_bull = bull_bar and (c[k] > h[k - 1]) and (b_rat[k] >= 0.48)
            eng_bear = bear_bar and (c[k] < l[k - 1]) and (b_rat[k] >= 0.48)
            pin_bull = (lw_p[k] >= 0.42) and (lw_r[k] >= 1.25) and (c[k] >= o[k] - 0.15 * T["rng"][k])
            pin_bear = (uw_p[k] >= 0.42) and (uw_r[k] >= 1.25) and (c[k] <= o[k] + 0.15 * T["rng"][k])
            rng_k = max(T["rng"][k], (0.0001 * c[k]) if is_eth else 1.0)
            atr_k = max(atr[k], (0.0002 * c[k]) if is_eth else 5.0)

            def _emit(arch_s: str, pod_s: str, dir_s: str, sw_ext: float, sl_m: float = 1.80, sq: bool = False):
                emitted_recent.append((i1_ts, pod_s, dir_s))
                if i1_ts != target_1m_ts:
                    return
                is_l = dir_s == "LONG"
                cl_loc = ((c[k] - l[k]) / rng_k) if is_l else ((h[k] - c[k]) / rng_k)
                row = {
                    "pod_id": pod_s, "arch": arch_s, "tf": tf_name, "direction": dir_s,
                    "sw_extreme": float(sw_ext), "tf_atr": float(atr_k), "sl_atr_m": sl_m, "is_squeeze_bo": sq,
                    "utc_hr": T["utc_hr"][k], "dow": T["dow"][k],
                    "adx": adx[k], "chop": chop[k], "rsi": rsi[k], "er20": er20[k],
                    "rpos40": rpos40[k], "vz": vz[k], "b_rat": b_rat[k],
                    "d_bull": T["d_bull"][k], "d_bear": T["d_bear"][k],
                    "h4_bull": T["h4_bull"][k], "h4_bear": T["h4_bear"][k],
                    "h1_bull": T["h1_bull"][k], "h1_bear": T["h1_bear"][k],
                    "ema200_dist": (c[k] - e200[k]) / atr_k, "ema20_dist": (c[k] - e20[k]) / atr_k,
                    "sp": sp[k], "close_loc": cl_loc, "rng_atr": rng_k / atr_k, "body_atr": T["body"][k] / atr_k,
                    "wick_pct": lw_p[k] if is_l else uw_p[k],
                    "is_eng": eng_bull if is_l else eng_bear, "is_pin": pin_bull if is_l else pin_bear,
                }
                row["regime_3"] = _c8_classify_3regime(row)
                at_target.append(row)

            if k - last_by_arch.get("PA1_SWEEP", -999) >= min_cd:
                sw_l_ok = (min(l[k], l[k - 1]) < sl20[k] - 0.15 * atr_k) and (c[k] > sl20[k]) and (pin_bull or eng_bull)
                sw_s_ok = (max(h[k], h[k - 1]) > sh20[k] + 0.15 * atr_k) and (c[k] < sh20[k]) and (pin_bear or eng_bear)
                if sw_l_ok or sw_s_ok:
                    d_p = "LONG" if sw_l_ok else "SHORT"
                    _emit("PA1_SWEEP", f"PA1_SWEEP_{tf_name.upper()}", d_p, min(l[k], l[k - 1]) if d_p == "LONG" else max(h[k], h[k - 1]))
                    last_by_arch["PA1_SWEEP"] = k
            if k - last_by_arch.get("PA2_TREND_PB", -999) >= min_cd:
                pb_l = (e20[k] > e50[k]) and (c[k] > e200[k]) and (min(l[k], l[k - 1]) <= e20[k] + 0.25 * atr_k) and (c[k] > e20[k]) and (eng_bull or pin_bull)
                pb_s = (e20[k] < e50[k]) and (c[k] < e200[k]) and (max(h[k], h[k - 1]) >= e20[k] - 0.25 * atr_k) and (c[k] < e20[k]) and (eng_bear or pin_bear)
                if pb_l or pb_s:
                    d_p = "LONG" if pb_l else "SHORT"
                    _emit("PA2_TREND_PB", f"PA2_TREND_PB_{tf_name.upper()}", d_p, min(l[k], l[k - 1]) if d_p == "LONG" else max(h[k], h[k - 1]))
                    last_by_arch["PA2_TREND_PB"] = k
            if k - last_by_arch.get("PA3_BOS_DISP", -999) >= min_cd:
                bos_l = (c[k] > sh10[k] + 0.08 * atr_k) and bull_bar and (b_rat[k] >= 0.52) and (vz[k] >= -0.3) and (e9[k] > e20[k])
                bos_s = (c[k] < sl10[k] - 0.08 * atr_k) and bear_bar and (b_rat[k] >= 0.52) and (vz[k] >= -0.3) and (e9[k] < e20[k])
                if bos_l or bos_s:
                    d_p = "LONG" if bos_l else "SHORT"
                    _emit("PA3_BOS_DISP", f"PA3_BOS_DISP_{tf_name.upper()}", d_p, l[k] if d_p == "LONG" else h[k], sl_m=1.95)
                    last_by_arch["PA3_BOS_DISP"] = k
            if tf_name in ("15m", "30m") and (k - last_by_arch.get("PA4_RANGE_PIN", -999) >= min_cd):
                rg_l = (l[k] <= sl10[k] + 0.20 * atr_k) and (c[k] > sl10[k]) and pin_bull and (chop[k] >= 48.0 or er20[k] <= 0.42)
                rg_s = (h[k] >= sh10[k] - 0.20 * atr_k) and (c[k] < sh10[k]) and pin_bear and (chop[k] >= 48.0 or er20[k] <= 0.42)
                if rg_l or rg_s:
                    d_p = "LONG" if rg_l else "SHORT"
                    _emit("PA4_RANGE_PIN", f"PA4_RANGE_PIN_{tf_name.upper()}", d_p, l[k] if d_p == "LONG" else h[k])
                    last_by_arch["PA4_RANGE_PIN"] = k
            if tf_name == "30m" and (k - last_by_arch.get("PA5_COIL_BO", -999) >= 4):
                w10 = (max(h[max(0, k - 10):k]) - min(l[max(0, k - 10):k])) / atr_k
                if w10 <= 3.6:
                    c_l = bull_bar and (c[k] > max(h[max(0, k - 10):k])) and (b_rat[k] >= 0.52)
                    c_s = bear_bar and (c[k] < min(l[max(0, k - 10):k])) and (b_rat[k] >= 0.52)
                    if c_l or c_s:
                        d_p = "LONG" if c_l else "SHORT"
                        _emit("PA5_COIL_BO", "PA5_COIL_BO_30M", d_p, sw4_l[k] if d_p == "LONG" else sw4_h[k], sl_m=1.80, sq=True)
                        last_by_arch["PA5_COIL_BO"] = k

    # P8_15M_OTE_L on 15m (used by BTC V4)
    T15 = tf_packs.get("15m")
    if T15 and T15["n"] >= 52 and (not is_eth):
        n15 = T15["n"]
        c, o, h, l = T15["c"], T15["o"], T15["h"], T15["l"]
        e9, e20, e50, e200, atr = T15["ema9"], T15["ema20"], T15["ema50"], T15["ema200"], T15["atr"]
        last_p8 = -999
        for k in range(max(50, n15 - 85), n15):
            rng_k = max(T15["rng"][k], 1.0); atr_k = max(atr[k], 5.0)
            bull_bar = c[k] > o[k]
            eng_bull = bull_bar and (c[k] > h[k - 1]) and (T15["b_rat"][k] >= 0.48)
            pin_bull = (T15["lw_pct"][k] >= 0.42) and (T15["lw_rat"][k] >= 1.25) and (c[k] >= o[k] - 0.15 * rng_k)
            ok = (
                (k - last_p8 >= 5) and (min(l[k], l[k - 1]) <= e20[k] + 0.20 * atr_k) and (c[k] > e9[k]) and (e20[k] > e50[k])
                and (0.15 <= T15["rpos40"][k] <= 0.46) and (eng_bull or pin_bull) and T15["h4_bull"][k] and (not T15["d_bear"][k])
                and T15["rsi"][k] <= 58.0 and ((c[k] - l[k]) / rng_k >= 0.60)
            )
            if not ok:
                continue
            e200_d = (c[k] - e200[k]) / atr_k; e20_d = (c[k] - e20[k]) / atr_k
            r_a = rng_k / atr_k; b_a = T15["body"][k] / atr_k
            if e200_d < -3.0 or T15["rsi"][k] >= 68.0 or r_a > 1.75 or (b_a > 0.95 and abs(e20_d) > 1.5):
                continue
            last_p8 = k
            i1_ts = T15["last_1m_ts"][k]
            emitted_recent.append((i1_ts, "P8_15M_OTE_L", "LONG"))
            if i1_ts == target_1m_ts:
                row = {
                    "pod_id": "P8_15M_OTE_L", "arch": "P8_15M_OTE", "tf": "15m", "direction": "LONG",
                    "sw_extreme": float(T15["sw4_l"][k]), "tf_atr": float(atr_k), "sl_atr_m": 1.80, "is_squeeze_bo": False,
                    "utc_hr": T15["utc_hr"][k], "dow": T15["dow"][k],
                    "adx": T15["adx"][k], "chop": T15["chop"][k], "rsi": T15["rsi"][k], "er20": T15["er20"][k],
                    "rpos40": T15["rpos40"][k], "vz": T15["vz"][k], "b_rat": T15["b_rat"][k],
                    "d_bull": T15["d_bull"][k], "d_bear": T15["d_bear"][k],
                    "h4_bull": T15["h4_bull"][k], "h4_bear": T15["h4_bear"][k],
                    "h1_bull": T15["h1_bull"][k], "h1_bear": T15["h1_bear"][k],
                    "ema200_dist": e200_d, "ema20_dist": e20_d, "sp": T15["sp"][k],
                    "close_loc": (c[k] - l[k]) / rng_k, "rng_atr": r_a, "body_atr": b_a,
                    "wick_pct": T15["lw_pct"][k], "is_eng": eng_bull, "is_pin": pin_bull,
                }
                row["regime_3"] = _c8_classify_3regime(row)
                at_target.append(row)

    # 1H Climax & SW20 Traps (`P15_VSA_CLIMAX_S_1H`, `ETH_SW20_1h_L/S`, `BTC_SW20_1h_S`, `BTC_VSA_CLX_1h_L`)
    T1h = tf_packs.get("1h")
    if T1h and T1h["n"] >= 52:
        nh = T1h["n"]
        c, o, h, l, atr = T1h["c"], T1h["o"], T1h["h"], T1h["l"], T1h["atr"]
        sh20, sl20 = T1h["sh20"], T1h["sl20"]
        last_p15 = -999; last_sw_l = -999; last_sw_s = -999; last_cl = -999
        for k in range(max(50, nh - 60), nh):
            i1_ts = T1h["last_1m_ts"][k]
            atr_p15 = max(atr[k], 1.0)
            rng_p15 = max(h[k] - l[k], 1e-6)
            e20d_p15 = (c[k] - T1h["ema20"][k]) / atr_p15
            uw_p15 = (h[k] - max(o[k], c[k])) / rng_p15
            if k - last_p15 >= 4 and T1h["vz"][k] >= 1.35 and T1h["rsi"][k] >= 62.0 and e20d_p15 >= 0.90 and (h[k] - c[k]) / rng_p15 >= 0.55 and (uw_p15 >= 0.30 or c[k] < o[k]):
                last_p15 = k
                emitted_recent.append((i1_ts, "P15_VSA_CLIMAX_S_1H", "SHORT"))
                if i1_ts == target_1m_ts:
                    reg3 = "FAST_VELOCITY" if (T1h["adx"][k] >= 25.0 or T1h["er20"][k] >= 0.35) else ("SIDEWAYS_CHOP" if T1h["chop"][k] >= 58.0 else "NORMAL_PA")
                    at_target.append({
                        "pod_id": "P15_VSA_CLIMAX_S_1H", "arch": "P15_HTF_VSA_CLIMAX_S", "tf": "1h", "direction": "SHORT",
                        "sw_extreme": float(h[k]), "tf_atr": float(atr_p15), "sl_atr_m": 1.85, "is_squeeze_bo": False,
                        "utc_hr": T1h["utc_hr"][k], "dow": T1h["dow"][k],
                        "adx": T1h["adx"][k], "chop": T1h["chop"][k], "rsi": T1h["rsi"][k], "er20": T1h["er20"][k],
                        "rpos40": T1h["rpos40"][k], "vz": T1h["vz"][k], "b_rat": T1h["b_rat"][k],
                        "d_bull": T1h["d_bull"][k], "d_bear": T1h["d_bear"][k],
                        "h4_bull": T1h["h4_bull"][k], "h4_bear": T1h["h4_bear"][k],
                        "h1_bull": T1h["h1_bull"][k], "h1_bear": T1h["h1_bear"][k],
                        "sp": T1h["sp"][k], "close_loc": (c[k] - l[k]) / rng_p15, "regime_3": reg3,
                    })

            ak = max(atr[k], (0.0004 * c[k]) if is_eth else 20.0)
            rk = max(h[k] - l[k], (0.0001 * c[k]) if is_eth else 1.0)
            low_2, high_2 = min(l[k], l[k - 1]), max(h[k], h[k - 1])
            if is_eth:
                if k - last_sw_l >= 4 and low_2 < sl20[k] - 0.12 * ak and c[k] > sl20[k] + 0.02 * ak and (c[k] - l[k]) / rk >= 0.55:
                    last_sw_l = k
                    emitted_recent.append((i1_ts, "ETH_SW20_1h_L", "LONG"))
                    if i1_ts == target_1m_ts:
                        reg3 = "FAST_VELOCITY" if (T1h["adx"][k] >= 25.0 or T1h["er20"][k] >= 0.35) else ("SIDEWAYS_CHOP" if T1h["chop"][k] >= 58.0 else "NORMAL_PA")
                        at_target.append({
                            "pod_id": "ETH_SW20_1h_L", "arch": "ETH_SW20_L", "tf": "1h", "direction": "LONG",
                            "sw_extreme": float(low_2), "tf_atr": float(max(atr[k], 0.5)), "sl_atr_m": 2.00, "is_squeeze_bo": False,
                            "utc_hr": T1h["utc_hr"][k], "dow": T1h["dow"][k],
                            "adx": T1h["adx"][k], "chop": T1h["chop"][k], "rsi": T1h["rsi"][k], "er20": T1h["er20"][k],
                            "rpos40": T1h["rpos40"][k], "vz": T1h["vz"][k], "b_rat": T1h["b_rat"][k],
                            "d_bull": T1h["d_bull"][k], "d_bear": T1h["d_bear"][k],
                            "h4_bull": T1h["h4_bull"][k], "h4_bear": T1h["h4_bear"][k],
                            "h1_bull": T1h["h1_bull"][k], "h1_bear": T1h["h1_bear"][k],
                            "sp": T1h["sp"][k], "close_loc": (c[k] - l[k]) / rk, "regime_3": reg3,
                        })
                if k - last_sw_s >= 4 and high_2 > sh20[k] + 0.12 * ak and c[k] < sh20[k] - 0.02 * ak and (h[k] - c[k]) / rk >= 0.55:
                    last_sw_s = k
                    emitted_recent.append((i1_ts, "ETH_SW20_1h_S", "SHORT"))
                    if i1_ts == target_1m_ts:
                        reg3 = "FAST_VELOCITY" if (T1h["adx"][k] >= 25.0 or T1h["er20"][k] >= 0.35) else ("SIDEWAYS_CHOP" if T1h["chop"][k] >= 58.0 else "NORMAL_PA")
                        at_target.append({
                            "pod_id": "ETH_SW20_1h_S", "arch": "ETH_SW20_S", "tf": "1h", "direction": "SHORT",
                            "sw_extreme": float(high_2), "tf_atr": float(max(atr[k], 0.5)), "sl_atr_m": 2.00, "is_squeeze_bo": False,
                            "utc_hr": T1h["utc_hr"][k], "dow": T1h["dow"][k],
                            "adx": T1h["adx"][k], "chop": T1h["chop"][k], "rsi": T1h["rsi"][k], "er20": T1h["er20"][k],
                            "rpos40": T1h["rpos40"][k], "vz": T1h["vz"][k], "b_rat": T1h["b_rat"][k],
                            "d_bull": T1h["d_bull"][k], "d_bear": T1h["d_bear"][k],
                            "h4_bull": T1h["h4_bull"][k], "h4_bear": T1h["h4_bear"][k],
                            "h1_bull": T1h["h1_bull"][k], "h1_bear": T1h["h1_bear"][k],
                            "sp": T1h["sp"][k], "close_loc": (c[k] - l[k]) / rk, "regime_3": reg3,
                        })
            else:
                if k - last_sw_s >= 4:
                    if low_2 < sl20[k] - 0.12 * ak and c[k] > sl20[k] + 0.02 * ak and (c[k] - l[k]) / rk >= 0.55:
                        last_sw_s = k
                    elif high_2 > sh20[k] + 0.12 * ak and c[k] < sh20[k] - 0.02 * ak and (h[k] - c[k]) / rk >= 0.55:
                        last_sw_s = k
                        emitted_recent.append((i1_ts, "BTC_SW20_1h_S", "SHORT"))
                        if i1_ts == target_1m_ts:
                            reg3 = "FAST_VELOCITY" if (T1h["adx"][k] >= 25.0 or T1h["er20"][k] >= 0.35) else ("SIDEWAYS_CHOP" if T1h["chop"][k] >= 58.0 else "NORMAL_PA")
                            at_target.append({
                                "pod_id": "BTC_SW20_1h_S", "arch": "BTC_SW20_S", "tf": "1h", "direction": "SHORT",
                                "sw_extreme": float(high_2), "tf_atr": float(max(atr[k], 0.5)), "sl_atr_m": 2.00, "is_squeeze_bo": False,
                                "utc_hr": T1h["utc_hr"][k], "dow": T1h["dow"][k],
                                "adx": T1h["adx"][k], "chop": T1h["chop"][k], "rsi": T1h["rsi"][k], "er20": T1h["er20"][k],
                                "rpos40": T1h["rpos40"][k], "vz": T1h["vz"][k], "b_rat": T1h["b_rat"][k],
                                "d_bull": T1h["d_bull"][k], "d_bear": T1h["d_bear"][k],
                                "h4_bull": T1h["h4_bull"][k], "h4_bear": T1h["h4_bear"][k],
                                "h1_bull": T1h["h1_bull"][k], "h1_bear": T1h["h1_bear"][k],
                                "sp": T1h["sp"][k], "close_loc": (c[k] - l[k]) / rk, "regime_3": reg3,
                            })
                e20d_b = (c[k] - T1h["ema20"][k]) / ak
                lw_b = (min(o[k], c[k]) - l[k]) / rk; uw_b = (h[k] - max(o[k], c[k])) / rk
                if k - last_cl >= 4:
                    if T1h["vz"][k] >= 1.35 and T1h["rsi"][k] >= 62.0 and e20d_b >= 0.90 and (h[k] - c[k]) / rk >= 0.55 and (uw_b >= 0.30 or c[k] < o[k]):
                        last_cl = k
                    elif T1h["vz"][k] >= 1.35 and T1h["rsi"][k] <= 38.0 and e20d_b <= -0.90 and (c[k] - l[k]) / rk >= 0.55 and (lw_b >= 0.30 or c[k] > o[k]):
                        last_cl = k
                        emitted_recent.append((i1_ts, "BTC_VSA_CLX_1h_L", "LONG"))
                        if i1_ts == target_1m_ts:
                            reg3 = "FAST_VELOCITY" if (T1h["adx"][k] >= 25.0 or T1h["er20"][k] >= 0.35) else ("SIDEWAYS_CHOP" if T1h["chop"][k] >= 58.0 else "NORMAL_PA")
                            at_target.append({
                                "pod_id": "BTC_VSA_CLX_1h_L", "arch": "BTC_VSA_CLX_L", "tf": "1h", "direction": "LONG",
                                "sw_extreme": float(l[k]), "tf_atr": float(max(atr[k], 0.5)), "sl_atr_m": 2.00, "is_squeeze_bo": False,
                                "utc_hr": T1h["utc_hr"][k], "dow": T1h["dow"][k],
                                "adx": T1h["adx"][k], "chop": T1h["chop"][k], "rsi": T1h["rsi"][k], "er20": T1h["er20"][k],
                                "rpos40": T1h["rpos40"][k], "vz": T1h["vz"][k], "b_rat": T1h["b_rat"][k],
                                "d_bull": T1h["d_bull"][k], "d_bear": T1h["d_bear"][k],
                                "h4_bull": T1h["h4_bull"][k], "h4_bear": T1h["h4_bear"][k],
                                "h1_bull": T1h["h1_bull"][k], "h1_bear": T1h["h1_bear"][k],
                                "sp": T1h["sp"][k], "close_loc": (c[k] - l[k]) / rk, "regime_3": reg3,
                            })

    # 4H `P16_4H_BOS_CONT` (ETH V4)
    if is_eth and len(b4_bars) >= 30 and (bar_close_ts % 14400 == 0):
        c4 = [b["close"] for b in b4_bars]
        o4 = [b["open"] for b in b4_bars]
        h4 = [b["high"] for b in b4_bars]
        l4 = [b["low"] for b in b4_bars]
        e9_4, e20_4, e50_4 = _c8_ewm_span(c4, 9), _c8_ewm_span(c4, 20), _c8_ewm_span(c4, 50)
        k = len(c4) - 1
        if b4_bars[k]["last_1m_ts"] == target_1m_ts:
            trs4 = [max(h4[j] - l4[j], abs(h4[j] - c4[max(0, j - 1)]), abs(l4[j] - c4[max(0, j - 1)])) for j in range(max(0, k - 13), k + 1)]
            atr4_raw = max(sum(trs4) / len(trs4), 0.0005 * c4[k])
            gains4 = [max(c4[j] - c4[j - 1], 0.0) if j > 0 else 0.0 for j in range(max(0, k - 13), k + 1)]
            losses4 = [max(c4[j - 1] - c4[j], 0.0) if j > 0 else 0.0 for j in range(max(0, k - 13), k + 1)]
            rsi4 = 100.0 - (100.0 / (1.0 + (sum(gains4) / len(gains4)) / max(sum(losses4) / len(losses4), 1e-9)))
            rng4 = max(h4[k] - l4[k], 1e-6)
            if e9_4[k] > e20_4[k] > e50_4[k] and c4[k - 1] < o4[k - 1] and c4[k] > h4[k - 1] and c4[k] > o4[k] and (c4[k] - l4[k]) / rng4 >= 0.60 and rsi4 <= 72.0:
                dt_u = datetime.fromtimestamp(target_1m_ts, tz=timezone.utc)
                at_target.append({
                    "pod_id": "P16_4H_BOS_CONT", "arch": "P16_4H_CONT_L", "tf": "4h", "direction": "LONG",
                    "sw_extreme": float(l4[k]), "tf_atr": float(min(atr4_raw, 0.0075 * c4[k])), "sl_atr_m": 0.85, "is_squeeze_bo": False,
                    "utc_hr": dt_u.hour, "dow": dt_u.weekday(),
                    "adx": 25.0, "chop": 50.0, "rsi": rsi4, "er20": 0.35, "rpos40": 0.5, "vz": 0.0, "b_rat": abs(c4[k] - o4[k]) / rng4,
                    "d_bull": True, "d_bear": True, "h4_bull": bool(c4[k] > e20_4[k]), "h4_bear": bool(c4[k] < e20_4[k]),
                    "h1_bull": bool(c4[k] > e20_4[k]), "h1_bear": bool(c4[k] < e20_4[k]),
                    "sp": b4_bars[k]["sp"], "close_loc": (c4[k] - l4[k]) / rng4, "regime_3": "FAST_VELOCITY",
                })

    for r in at_target:
        d_s = r["direction"]
        r["cofire_pods"] = max(1, len({pid for ts_e, pid, dr_e in emitted_recent if dr_e == d_s and 0 <= (target_1m_ts - ts_e) <= 900}))
    return at_target


def _c8_scan_gold_raw_tail(tf_packs: Dict[str, Dict[str, Any]], d_bars: List[Dict[str, Any]], b4_bars: List[Dict[str, Any]], bar_close_ts: int) -> List[Dict[str, Any]]:
    """Reconstructs exact Gold Cycle-6 + Cycle-8 (`P13/P15/P16`) tail bar-cooldowns at `bar_close_ts`."""
    target_1m_ts = bar_close_ts - 60
    emitted_recent: List[Tuple[int, str, str]] = []
    at_target: List[Dict[str, Any]] = []

    def _gold_mkt_ok(dow_v: int, hr_v: int, mn_v: int) -> bool:
        hm = hr_v * 60 + mn_v
        if dow_v == 5 or (dow_v == 6 and hm < 22 * 60 + 30) or (dow_v == 4 and hm >= 20 * 60):
            return False
        if (20 * 60 + 45) <= hm <= (22 * 60 + 15):
            return False
        return True

    for tf_name, min_cd in [("15m", 4), ("30m", 3), ("1h", 2)]:
        T = tf_packs.get(tf_name)
        if not T or T["n"] < 50:
            continue
        n = T["n"]
        o, h, l, c, sp = T["o"], T["h"], T["l"], T["c"], T["sp"]
        e9, e20, e50, e200 = T["ema9"], T["ema20"], T["ema50"], T["ema200"]
        atr, adx, chop, rsi, vz = T["atr"], T["adx"], T["chop"], T["rsi"], T["vz"]
        b_rat, uw_r, lw_r, uw_p, lw_p = T["b_rat"], T["uw_rat"], T["lw_rat"], T["uw_pct"], T["lw_pct"]
        sh10, sl10, sh20, sl20 = T["sh10"], T["sl10"], T["sh20"], T["sl20"]
        sw4_l, sw4_h, er20, rpos40 = T["sw4_l"], T["sw4_h"], T["er20"], T["rpos40"]
        last_by_arch: Dict[str, int] = {}

        for k in range(max(45, n - 85), n):
            if not _gold_mkt_ok(T["dow"][k], T["utc_hr"][k], T["mins"][k]):
                continue
            i1_ts = T["last_1m_ts"][k]
            bull_bar, bear_bar = c[k] > o[k], c[k] < o[k]
            eng_bull = bull_bar and (c[k] > h[k - 1]) and (b_rat[k] >= 0.48)
            eng_bear = bear_bar and (c[k] < l[k - 1]) and (b_rat[k] >= 0.48)
            pin_bull = (lw_p[k] >= 0.42) and (lw_r[k] >= 1.25) and (c[k] >= o[k] - 0.15 * T["rng"][k])
            pin_bear = (uw_p[k] >= 0.42) and (uw_r[k] >= 1.25) and (c[k] <= o[k] + 0.15 * T["rng"][k])
            rng_k = max(T["rng"][k], 0.05)

            def _emit_g(arch_s: str, dir_s: str, sw_ext: float):
                pod_s = f"{arch_s}_{tf_name.upper()}"
                emitted_recent.append((i1_ts, pod_s, dir_s))
                if i1_ts != target_1m_ts:
                    return
                is_l = dir_s == "LONG"
                row = {
                    "pod_id": pod_s, "arch": arch_s, "tf": tf_name, "direction": dir_s,
                    "sw_extreme": float(sw_ext), "tf_atr": float(atr[k]), "sl_atr_m": 1.80,
                    "is_squeeze_bo": (arch_s == "PA5_COIL_BO"),
                    "utc_hr": T["utc_hr"][k], "dow": T["dow"][k],
                    "adx": adx[k], "chop": chop[k], "rsi": rsi[k], "er20": er20[k],
                    "rpos40": rpos40[k], "vz": vz[k], "b_rat": b_rat[k],
                    "d_bull": T["d_bull"][k], "d_bear": T["d_bear"][k],
                    "h4_bull": T["h4_bull"][k], "h4_bear": T["h4_bear"][k],
                    "h1_bull": T["h1_bull"][k], "h1_bear": T["h1_bear"][k],
                    "ema200_dist": (c[k] - e200[k]) / max(atr[k], 0.5),
                    "ema20_dist": (c[k] - e20[k]) / max(atr[k], 0.5),
                    "sp": sp[k],
                    "close_loc": ((c[k] - l[k]) / rng_k) if is_l else ((h[k] - c[k]) / rng_k),
                    "rng_atr": rng_k / max(atr[k], 0.1),
                    "body_atr": T["body"][k] / max(atr[k], 0.1),
                    "wick_pct": lw_p[k] if is_l else uw_p[k],
                    "is_eng": (b_rat[k] >= 0.48) if arch_s == "PA5_COIL_BO" else (eng_bull if is_l else eng_bear),
                    "is_pin": ((lw_p[k] >= 0.42) if is_l else (uw_p[k] >= 0.42)) if arch_s == "PA5_COIL_BO" else (pin_bull if is_l else pin_bear),
                }
                row["regime_3"] = _c8_classify_3regime(row)
                at_target.append(row)

            if k - last_by_arch.get("PA1_SWEEP", -999) >= min_cd:
                sw_l_ok = (min(l[k], l[k - 1]) < sl20[k] - 0.15 * atr[k]) and (c[k] > sl20[k]) and (pin_bull or eng_bull)
                sw_s_ok = (max(h[k], h[k - 1]) > sh20[k] + 0.15 * atr[k]) and (c[k] < sh20[k]) and (pin_bear or eng_bear)
                if sw_l_ok or sw_s_ok:
                    d_p = "LONG" if sw_l_ok else "SHORT"
                    _emit_g("PA1_SWEEP", d_p, min(l[k], l[k - 1]) if d_p == "LONG" else max(h[k], h[k - 1]))
                    last_by_arch["PA1_SWEEP"] = k
            if k - last_by_arch.get("PA2_TREND_PB", -999) >= min_cd:
                pb_l = (e20[k] > e50[k]) and (c[k] > e200[k]) and (min(l[k], l[k - 1]) <= e20[k] + 0.25 * atr[k]) and (c[k] > e20[k]) and (eng_bull or pin_bull)
                pb_s = (e20[k] < e50[k]) and (c[k] < e200[k]) and (max(h[k], h[k - 1]) >= e20[k] - 0.25 * atr[k]) and (c[k] < e20[k]) and (eng_bear or pin_bear)
                if pb_l or pb_s:
                    d_p = "LONG" if pb_l else "SHORT"
                    _emit_g("PA2_TREND_PB", d_p, sw4_l[k] if d_p == "LONG" else sw4_h[k])
                    last_by_arch["PA2_TREND_PB"] = k
            if tf_name in ("15m", "30m") and (k - last_by_arch.get("PA3_BOS_DISP", -999) >= min_cd):
                bos_l = (c[k] > sh10[k]) and (c[k - 1] <= sh10[k]) and bull_bar and (b_rat[k] >= 0.55) and (e9[k] > e20[k])
                bos_s = (c[k] < sl10[k]) and (c[k - 1] >= sl10[k]) and bear_bar and (b_rat[k] >= 0.55) and (e9[k] < e20[k])
                if bos_l or bos_s:
                    d_p = "LONG" if bos_l else "SHORT"
                    _emit_g("PA3_BOS_DISP", d_p, sw4_l[k] if d_p == "LONG" else sw4_h[k])
                    last_by_arch["PA3_BOS_DISP"] = k
            if k - last_by_arch.get("PA4_RANGE_PIN", -999) >= min_cd:
                rg_l = (rpos40[k] <= 0.22) and pin_bull and (rsi[k] <= 42.0)
                rg_s = (rpos40[k] >= 0.78) and pin_bear and (rsi[k] >= 58.0)
                if rg_l or rg_s:
                    d_p = "LONG" if rg_l else "SHORT"
                    _emit_g("PA4_RANGE_PIN", d_p, l[k] if d_p == "LONG" else h[k])
                    last_by_arch["PA4_RANGE_PIN"] = k
            if tf_name == "30m" and (k - last_by_arch.get("PA5_COIL_BO", -999) >= 5):
                box_h, box_l = max(h[k - 4:k]), min(l[k - 4:k])
                if (box_h - box_l) <= 2.4 * atr[k]:
                    ok_b = (c[k] > box_h) and bull_bar and b_rat[k] >= 0.50 and vz[k] >= 0.70 and T["h1_bull"][k]
                    ok_s = (c[k] < box_l) and bear_bar and b_rat[k] >= 0.50 and vz[k] >= 0.70 and T["h1_bear"][k]
                    if ok_b or ok_s:
                        d_p = "LONG" if ok_b else "SHORT"
                        _emit_g("PA5_COIL_BO", d_p, min(l[k], box_l) if d_p == "LONG" else max(h[k], box_h))
                        last_by_arch["PA5_COIL_BO"] = k

    # Gold 15m P8_15M_OTE_L & P9_15M_CLIMAX_S
    T15 = tf_packs.get("15m")
    if T15 and T15["n"] >= 55:
        n15 = T15["n"]
        c, o, h, l = T15["c"], T15["o"], T15["h"], T15["l"]
        e9, e20, e50, e200, atr = T15["ema9"], T15["ema20"], T15["ema50"], T15["ema200"], T15["atr"]
        z20_arr = []
        for j in range(n15):
            w20 = c[max(0, j - 19):j + 1]
            if len(w20) >= 5:
                m20 = sum(w20) / len(w20)
                s20 = max(_sample_std(w20, m20), 0.2)
                z20_arr.append((c[j] - m20) / s20)
            else:
                z20_arr.append(0.0)
        last_p8, last_p9 = -999, -999
        for k in range(max(50, n15 - 85), n15):
            if not _gold_mkt_ok(T15["dow"][k], T15["utc_hr"][k], T15["mins"][k]):
                continue
            if T15["dow"][k] == 6 or T15["utc_hr"][k] in C8_DEAD_HRS_GOLD_BASE or T15["utc_hr"][k] == 12:
                continue
            i1_ts = T15["last_1m_ts"][k]
            rng_k = max(T15["rng"][k], 0.05)
            bull_bar, bear_bar = c[k] > o[k], c[k] < o[k]
            eng_bull = bull_bar and (c[k] > h[k - 1]) and (T15["b_rat"][k] >= 0.48)
            eng_bear = bear_bar and (c[k] < l[k - 1]) and (T15["b_rat"][k] >= 0.48)
            pin_bull = (T15["lw_pct"][k] >= 0.42) and (T15["lw_rat"][k] >= 1.25) and (c[k] >= o[k] - 0.15 * rng_k)
            pin_bear = (T15["uw_pct"][k] >= 0.42) and (T15["uw_rat"][k] >= 1.25) and (c[k] <= o[k] + 0.15 * rng_k)
            z20_m3 = max(z20_arr[max(0, k - 2):k + 1])

            for pid, arch_s, dir_s, sw_ext, trig in [
                ("P8_15M_OTE_L", "P8_15M_OTE", "LONG", T15["sw4_l"][k],
                 (k - last_p8 >= 5) and (T15["utc_hr"][k] not in (6, 9, 10, 12)) and (min(l[k], l[k - 1]) <= e20[k] + 0.20 * atr[k]) and (c[k] > e9[k]) and (e20[k] > e50[k]) and (0.15 <= T15["rpos40"][k] <= 0.46) and (eng_bull or pin_bull) and T15["h4_bull"][k] and (not T15["d_bear"][k]) and T15["rsi"][k] <= 58.0 and ((c[k] - l[k]) / rng_k >= 0.60)),
                ("P9_15M_CLIMAX_S", "P9_15M_CLIMAX", "SHORT", max(h[k], h[k - 1]),
                 (k - last_p9 >= 5) and (T15["adx"][k] < 26.0 or T15["chop"][k] >= 48.0) and (z20_m3 >= 1.35) and (T15["vz"][k] >= 1.10) and (pin_bear or eng_bear) and (not T15["d_bull"][k]) and ((h[k] - c[k]) / rng_k >= 0.58)),
            ]:
                if not trig:
                    continue
                is_l = dir_s == "LONG"
                e200_d = (c[k] - e200[k]) / max(atr[k], 0.5)
                e20_d = (c[k] - e20[k]) / max(atr[k], 0.5)
                r_a = rng_k / max(atr[k], 0.1); b_a = T15["body"][k] / max(atr[k], 0.1)
                if (is_l and e200_d < -3.0) or ((not is_l) and e200_d > 3.0) or (is_l and T15["rsi"][k] >= 68.0) or (r_a > 1.75) or (b_a > 0.95 and abs(e20_d) > 1.5):
                    continue
                if pid == "P8_15M_OTE_L":
                    last_p8 = k
                else:
                    last_p9 = k
                emitted_recent.append((i1_ts, pid, dir_s))
                if i1_ts == target_1m_ts:
                    row = {
                        "pod_id": pid, "arch": arch_s, "tf": "15m", "direction": dir_s,
                        "sw_extreme": float(sw_ext), "tf_atr": float(atr[k]), "sl_atr_m": 1.80, "is_squeeze_bo": False,
                        "utc_hr": T15["utc_hr"][k], "dow": T15["dow"][k],
                        "adx": T15["adx"][k], "chop": T15["chop"][k], "rsi": T15["rsi"][k], "er20": T15["er20"][k],
                        "rpos40": T15["rpos40"][k], "vz": T15["vz"][k], "b_rat": T15["b_rat"][k],
                        "d_bull": T15["d_bull"][k], "d_bear": T15["d_bear"][k],
                        "h4_bull": T15["h4_bull"][k], "h4_bear": T15["h4_bear"][k],
                        "h1_bull": T15["h1_bull"][k], "h1_bear": T15["h1_bear"][k],
                        "ema200_dist": e200_d, "ema20_dist": e20_d, "sp": T15["sp"][k],
                        "close_loc": ((c[k] - l[k]) / rng_k) if is_l else ((h[k] - c[k]) / rng_k),
                        "rng_atr": r_a, "body_atr": b_a,
                        "wick_pct": T15["lw_pct"][k] if is_l else T15["uw_pct"][k],
                        "is_eng": eng_bull if is_l else eng_bear, "is_pin": pin_bull if is_l else pin_bear,
                    }
                    row["regime_3"] = _c8_classify_3regime(row)
                    at_target.append(row)

    # Gold C8 New Pods (`P13_PDH_SWEEP_30M`, `P13_PDL_RETEST_30M`, `P15_VSA_CLIMAX_S_1H`, `P16_4H_BOS_CONT`)
    T30 = tf_packs.get("30m")
    if T30 and T30["n"] >= 20:
        n30 = T30["n"]
        c, o, h, l, atr = T30["c"], T30["o"], T30["h"], T30["l"], T30["atr"]
        last_k1, last_k2 = -10, -10
        for k in range(max(10, n30 - 60), n30):
            i1_ts = T30["last_1m_ts"][k]
            pdh_v, pdl_v = _c8_lookup_prev_day_hl(d_bars, i1_ts)
            if math.isnan(pdh_v) or math.isnan(pdl_v):
                continue
            ak = max(atr[k], 1.0); rk = max(h[k] - l[k], 1e-6)
            low_2, high_2 = min(l[k], l[k - 1]), max(h[k], h[k - 1])
            reg3 = "FAST_VELOCITY" if (T30["adx"][k] >= 25.0 or T30["er20"][k] >= 0.35) else ("SIDEWAYS_CHOP" if T30["chop"][k] >= 58.0 else "NORMAL_PA")
            if k - last_k1 >= 4:
                if low_2 < pdl_v - 0.05 * ak and c[k] > pdl_v + 0.02 * ak and (c[k] - l[k]) / rk >= 0.58 and T30["h4_bull"][k]:
                    last_k1 = k
                elif high_2 > pdh_v + 0.05 * ak and c[k] < pdh_v - 0.02 * ak and (h[k] - c[k]) / rk >= 0.58 and (T30["h4_bear"][k] or T30["rsi"][k] >= 63.0):
                    last_k1 = k
                    if i1_ts == target_1m_ts:
                        dt_i1 = datetime.fromtimestamp(i1_ts, tz=timezone.utc)
                        at_target.append({
                            "pod_id": "P13_PDH_SWEEP_30M", "arch": "P13_PDH_SWEEP_S", "tf": "30m", "direction": "SHORT",
                            "sw_extreme": float(high_2), "tf_atr": float(max(atr[k], 0.5)), "sl_atr_m": 1.80, "is_squeeze_bo": False,
                            "utc_hr": dt_i1.hour, "dow": dt_i1.weekday(),
                            "adx": T30["adx"][k], "chop": T30["chop"][k], "rsi": T30["rsi"][k], "er20": T30["er20"][k],
                            "rpos40": T30["rpos40"][k], "vz": T30["vz"][k], "b_rat": T30["b_rat"][k],
                            "d_bull": T30["d_bull"][k], "d_bear": T30["d_bear"][k],
                            "h4_bull": T30["h4_bull"][k], "h4_bear": T30["h4_bear"][k],
                            "h1_bull": T30["h1_bull"][k], "h1_bear": T30["h1_bear"][k],
                            "sp": T30["sp"][k], "close_loc": (c[k] - l[k]) / rk, "regime_3": reg3, "cofire_pods": 1,
                        })
            if k - last_k2 >= 6:
                if c[k - 1] > pdh_v and l[k] <= pdh_v + 0.25 * ak and c[k] > pdh_v + 0.05 * ak and c[k] > o[k] and (c[k] - l[k]) / rk >= 0.55 and T30["h1_bull"][k]:
                    last_k2 = k
                elif c[k - 1] < pdl_v and h[k] >= pdl_v - 0.25 * ak and c[k] < pdl_v - 0.05 * ak and c[k] < o[k] and (h[k] - c[k]) / rk >= 0.55 and T30["h1_bear"][k]:
                    last_k2 = k
                    if T30["adx"][k] >= 20.0 and i1_ts == target_1m_ts:
                        dt_i1 = datetime.fromtimestamp(i1_ts, tz=timezone.utc)
                        at_target.append({
                            "pod_id": "P13_PDL_RETEST_30M", "arch": "P13_PDL_RETEST_S", "tf": "30m", "direction": "SHORT",
                            "sw_extreme": float(h[k]), "tf_atr": float(max(atr[k], 0.5)), "sl_atr_m": 1.80, "is_squeeze_bo": False,
                            "utc_hr": dt_i1.hour, "dow": dt_i1.weekday(),
                            "adx": T30["adx"][k], "chop": T30["chop"][k], "rsi": T30["rsi"][k], "er20": T30["er20"][k],
                            "rpos40": T30["rpos40"][k], "vz": T30["vz"][k], "b_rat": T30["b_rat"][k],
                            "d_bull": T30["d_bull"][k], "d_bear": T30["d_bear"][k],
                            "h4_bull": T30["h4_bull"][k], "h4_bear": T30["h4_bear"][k],
                            "h1_bull": T30["h1_bull"][k], "h1_bear": T30["h1_bear"][k],
                            "sp": T30["sp"][k], "close_loc": (c[k] - l[k]) / rk, "regime_3": reg3, "cofire_pods": 1,
                        })

    T1h = tf_packs.get("1h")
    if T1h and T1h["n"] >= 20:
        nh = T1h["n"]
        c, o, h, l, atr = T1h["c"], T1h["o"], T1h["h"], T1h["l"], T1h["atr"]
        last_p15 = -10
        for k in range(max(10, nh - 50), nh):
            i1_ts = T1h["last_1m_ts"][k]
            ak = max(atr[k], 1.0); rk = max(h[k] - l[k], 1e-6)
            e20d = (c[k] - T1h["ema20"][k]) / ak
            uw = (h[k] - max(o[k], c[k])) / rk
            if k - last_p15 >= 4 and T1h["vz"][k] >= 1.35 and T1h["rsi"][k] >= 62.0 and e20d >= 0.90 and (h[k] - c[k]) / rk >= 0.55 and (uw >= 0.30 or c[k] < o[k]):
                last_p15 = k
                if i1_ts == target_1m_ts:
                    dt_i1 = datetime.fromtimestamp(i1_ts, tz=timezone.utc)
                    reg3 = "FAST_VELOCITY" if (T1h["adx"][k] >= 25.0 or T1h["er20"][k] >= 0.35) else ("SIDEWAYS_CHOP" if T1h["chop"][k] >= 58.0 else "NORMAL_PA")
                    at_target.append({
                        "pod_id": "P15_VSA_CLIMAX_S_1H", "arch": "P15_HTF_VSA_CLIMAX_S", "tf": "1h", "direction": "SHORT",
                        "sw_extreme": float(h[k]), "tf_atr": float(max(atr[k], 0.5)), "sl_atr_m": 1.85, "is_squeeze_bo": False,
                        "utc_hr": dt_i1.hour, "dow": dt_i1.weekday(),
                        "adx": T1h["adx"][k], "chop": T1h["chop"][k], "rsi": T1h["rsi"][k], "er20": T1h["er20"][k],
                        "rpos40": T1h["rpos40"][k], "vz": T1h["vz"][k], "b_rat": T1h["b_rat"][k],
                        "d_bull": T1h["d_bull"][k], "d_bear": T1h["d_bear"][k],
                        "h4_bull": T1h["h4_bull"][k], "h4_bear": T1h["h4_bear"][k],
                        "h1_bull": T1h["h1_bull"][k], "h1_bear": T1h["h1_bear"][k],
                        "sp": T1h["sp"][k], "close_loc": (c[k] - l[k]) / rk, "regime_3": reg3, "cofire_pods": 1,
                    })

    if len(b4_bars) >= 30 and (bar_close_ts % 14400 == 0):
        c4 = [b["close"] for b in b4_bars]; o4 = [b["open"] for b in b4_bars]
        h4 = [b["high"] for b in b4_bars]; l4 = [b["low"] for b in b4_bars]
        e9_4, e20_4, e50_4 = _c8_ewm_span(c4, 9), _c8_ewm_span(c4, 20), _c8_ewm_span(c4, 50)
        k = len(c4) - 1
        if b4_bars[k]["last_1m_ts"] == target_1m_ts:
            trs4 = [max(h4[j] - l4[j], abs(h4[j] - c4[max(0, j - 1)]), abs(l4[j] - c4[max(0, j - 1)])) for j in range(max(0, k - 13), k + 1)]
            atr4_raw = max(sum(trs4) / len(trs4), 5.0)
            gains4 = [max(c4[j] - c4[j - 1], 0.0) if j > 0 else 0.0 for j in range(max(0, k - 13), k + 1)]
            losses4 = [max(c4[j - 1] - c4[j], 0.0) if j > 0 else 0.0 for j in range(max(0, k - 13), k + 1)]
            rsi4 = 100.0 - (100.0 / (1.0 + (sum(gains4) / len(gains4)) / max(sum(losses4) / len(losses4), 1e-9)))
            rng4 = max(h4[k] - l4[k], 1e-6)
            if e9_4[k] > e20_4[k] > e50_4[k] and c4[k - 1] < o4[k - 1] and c4[k] > h4[k - 1] and c4[k] > o4[k] and (c4[k] - l4[k]) / rng4 >= 0.60 and rsi4 <= 72.0:
                dt_u = datetime.fromtimestamp(target_1m_ts, tz=timezone.utc)
                at_target.append({
                    "pod_id": "P16_4H_BOS_CONT", "arch": "P16_4H_CONT_L", "tf": "4h", "direction": "LONG",
                    "sw_extreme": float(l4[k]), "tf_atr": float(min(atr4_raw, 26.0)), "sl_atr_m": 0.85, "is_squeeze_bo": False,
                    "utc_hr": dt_u.hour, "dow": dt_u.weekday(),
                    "adx": 25.0, "chop": 50.0, "rsi": rsi4, "er20": 0.35, "rpos40": 0.5, "vz": 0.0, "b_rat": abs(c4[k] - o4[k]) / rng4,
                    "d_bull": True, "d_bear": True, "h4_bull": bool(c4[k] > e20_4[k]), "h4_bear": bool(c4[k] < e20_4[k]),
                    "h1_bull": bool(c4[k] > e20_4[k]), "h1_bear": bool(c4[k] < e20_4[k]),
                    "sp": b4_bars[k]["sp"], "close_loc": (c4[k] - l4[k]) / rng4, "regime_3": "FAST_VELOCITY", "cofire_pods": 1,
                })

    for r in at_target:
        if "cofire_pods" not in r:
            d_s = r["direction"]
            r["cofire_pods"] = max(1, len({pid for ts_e, pid, dr_e in emitted_recent if dr_e == d_s and 0 <= (target_1m_ts - ts_e) <= 900}))
    return at_target


def evaluate_c8_pure_pa_signal(symbol: str, b_ts: int, c_px: float, ctx: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Evaluates exact Cycle-8 Pure-PA + Frozen Next-Candle ML + Live L2 Hostility Veto strictly at
    completed `15m / 30m / 1h / 4h` candle boundaries (`bar_close_ts % 900 == 0`).
    """
    bar_close_ts = int(b_ts) + 60
    if (bar_close_ts % 900) != 0:
        return None
    m = HUB.markets[symbol]
    utc_day = datetime.fromtimestamp(int(b_ts), tz=timezone.utc).strftime("%Y-%m-%d")
    if b_ts < m.c8_pa_sl_until or int(m.c8_day_sls_pa.get(utc_day, 0)) >= int(PAIR_SPECS[symbol]["max_pa_sls_per_day"]):
        return None

    b15 = _c8_build_completed_tf_bars(symbol, "15m", 900, bar_close_ts, max_keep=1200)
    b30 = _c8_build_completed_tf_bars(symbol, "30m", 1800, bar_close_ts, max_keep=1200)
    b1h = _c8_build_completed_tf_bars(symbol, "1h", 3600, bar_close_ts, max_keep=1200)
    b4h = _c8_build_completed_tf_bars(symbol, "4h", 14400, bar_close_ts, max_keep=800)
    b1d = _c8_build_completed_tf_bars(symbol, "1d", 86400, bar_close_ts, max_keep=400)

    h1_bias = _c8_compute_htf_bias_series(symbol, "1h", b1h)
    h4_bias = _c8_compute_htf_bias_series(symbol, "4h", b4h)
    d_bias = _c8_compute_htf_bias_series(symbol, "1d", b1d)

    tf_packs: Dict[str, Dict[str, Any]] = {}
    for tfn, b_list in [("15m", b15), ("30m", b30), ("1h", b1h)]:
        if len(b_list) >= 30:
            tf_packs[tfn] = _c8_compute_tf_pack(symbol, b_list, h1_bias, h4_bias, d_bias, b1d)
    if "15m" not in tf_packs or "30m" not in tf_packs:
        return None

    raw_cands = (
        _c8_scan_gold_raw_tail(tf_packs, b1d, b4h, bar_close_ts)
        if symbol == "XAUTUSD"
        else _c8_scan_crypto_raw_tail(symbol, tf_packs, b1d, b4h, bar_close_ts)
    )
    if not raw_cands:
        return None

    qualified: List[Dict[str, Any]] = []
    sp_cur = float(ctx.get("spread", PAIR_SPECS[symbol]["default_spread"]))
    half_sp = 0.5 * sp_cur

    for c in raw_cands:
        pod_id = str(c["pod_id"])
        if b_ts < int(m.c8_pod_sl_until.get(pod_id, 0)):
            continue
        dirc = str(c["direction"])
        is_l = dirc == "LONG"
        c["p_align"] = _c8_score_p_align(symbol, c["tf"], dirc, tf_packs["15m"], tf_packs["30m"])

        if symbol == "ETHUSD":
            # Exact `filter_eth_c8` (V4 Scaled Champion)
            if c["utc_hr"] in (21, 22, 0, 1, 2, 9, 17, 5) or c["dow"] in (3, 5) or c["vz"] < 0.0 or c["p_align"] < 0.47 or c["adx"] >= 50.0:
                continue
            if dirc == "SHORT" and c["rpos40"] < 0.20:
                continue
            keep_eth = False
            if pod_id == "ETH_SW20_1h_L" and (not c["d_bear"]) and c["h4_bull"]:
                keep_eth = True
            elif pod_id == "PA1_SWEEP_1H" and dirc == "SHORT" and (not c["d_bull"]) and c["rsi"] >= 45.0:
                keep_eth = True
            else:
                if pod_id == "PA2_TREND_PB_30M" and c["regime_3"] == "TREND_PULLBACK":
                    continue
                if dirc == "LONG" and (not c["h4_bull"]) and (not c["h4_bear"]):
                    continue
                if dirc == "SHORT" and (not c["h1_bull"]) and (not c["h1_bear"]):
                    continue
                if pod_id == "P15_VSA_CLIMAX_S_1H":
                    keep_eth = True
                elif pod_id == "PA2_TREND_PB_30M" and dirc == "LONG" and c["d_bull"]:
                    keep_eth = True
                elif pod_id == "PA3_BOS_DISP_1H" and dirc == "LONG" and c["h4_bull"] and c["adx"] >= 22.0:
                    keep_eth = True
                elif pod_id == "PA2_TREND_PB_1H" and ((dirc == "LONG" and c["d_bull"]) or (dirc == "SHORT" and c["d_bear"])):
                    keep_eth = True
                elif pod_id == "PA2_TREND_PB_15M" and dirc == "LONG" and c["h4_bull"] and c["d_bull"] and c["close_loc"] >= 0.60 and c["adx"] >= 24.0:
                    keep_eth = True
                elif pod_id == "ETH_SW20_1h_S" and (not c["d_bull"]) and (not c["h4_bear"]):
                    keep_eth = True
                elif pod_id == "P16_4H_BOS_CONT":
                    keep_eth = True
                elif pod_id == "PA5_COIL_BO_30M" and dirc == "SHORT" and c["d_bear"]:
                    keep_eth = True
                elif pod_id == "PA4_RANGE_PIN_15M" and dirc == "LONG" and (not c["d_bear"]) and c["chop"] >= 52.0:
                    keep_eth = True
            if not keep_eth or _c8_is_l2_hostile_live("ETHUSD", dirc, ctx):
                continue

            slip = round(max(0.05, 0.000015 * c_px), 2)
            epx = round(c_px + ((half_sp + slip) if is_l else -(half_sp + slip)), 2)
            ex_cfg = C8_EX_CONFIGS["ETH_CRYPTO_V4"]
            raw_sw = ((epx - c["sw_extreme"]) if is_l else (c["sw_extreme"] - epx)) + 0.30 * c["tf_atr"]
            sl_d = round(max(round(0.0055 * epx, 2), min(round(0.0160 * epx, 2), max(raw_sw, ex_cfg["sl_atr_m"] * c["tf_atr"]))), 2)

            scale = 1.00
            if pod_id in ("P15_VSA_CLIMAX_S_1H", "PA3_BOS_DISP_1H", "P16_4H_BOS_CONT"):
                scale += 0.35
            elif pod_id in ("PA2_TREND_PB_1H", "PA2_TREND_PB_30M", "ETH_SW20_1h_S", "ETH_SW20_1h_L", "PA3_BOS_DISP_30M"):
                scale += 0.15
            if (0.20 <= c["rpos40"] <= 0.40) or (c["rpos40"] >= 0.80):
                scale += 0.20
            if c["p_align"] >= 0.50:
                scale += 0.25
            if c["er20"] >= 0.30 or c["chop"] < 42.0:
                scale += 0.15
            if c["utc_hr"] in (6, 7, 11, 15, 16, 18, 19):
                scale += 0.15
            if (is_l and c["h1_bull"]) or ((not is_l) and c["h1_bear"]):
                scale += 0.10
            if pod_id == "PA5_COIL_BO_30M":
                scale *= (0.90 if is_l else 0.75)
            if c["rpos40"] < 0.20:
                scale *= 0.80
            scale = round(min(2.15, max(0.65, scale)), 2)
            ex_key = "ETH_CRYPTO_V4"
            ag_id = {"PA2_TREND_PB": "17:ATLAS", "PA1_SWEEP": "5:LEO", "PA4_RANGE_PIN": "9:ELENA", "PA3_BOS_DISP": "6:KAI", "PA5_COIL_BO": "28:COIL_BREAK", "P15_HTF_VSA_CLIMAX_S": "34:VSA_CLIMAX_1H", "P16_4H_CONT_L": "37:WAVE_4H_BOS", "ETH_SW20_S": "5:LEO", "ETH_SW20_L": "5:LEO"}.get(c["arch"], "17:ATLAS")

        elif symbol == "XAUTUSD":
            # Exact Gold Cycle-8 V3 Gatekeeper + `filter_gold_c8_v2`
            if pod_id == "PA5_COIL_BO_30M" and c["adx"] < 24.0:
                continue
            arch = c["arch"]
            if arch in ("P13_PDH_SWEEP_S", "P16_4H_CONT_L"):
                dec = "SCALP_ONLY"
            elif arch in ("P13_PDL_RETEST_S", "P15_HTF_VSA_CLIMAX_S"):
                dec = "EXECUTE"
            elif arch in ("P8_15M_OTE", "P9_15M_CLIMAX"):
                if c["utc_hr"] == 12 or (arch == "P9_15M_CLIMAX" and c["h1_bull"] and c["adx"] >= 22.0):
                    continue
                dec = "SCALP_ONLY" if arch == "P8_15M_OTE" else "EXECUTE"
            else:
                if c["utc_hr"] == 12:
                    continue
                dec, _, _ = _c8_gold_g6_gatekeeper(c)
                if dec == "SKIP" or (arch == "PA3_BOS_DISP" and is_l and c["regime_3"] == "FAST_VELOCITY"):
                    continue
                if c["p_align"] >= 0.515:
                    dec = "EXECUTE"

            if c["utc_hr"] in (9, 12, 20):
                continue
            if pod_id == "P15_VSA_CLIMAX_S_1H" and c["utc_hr"] < 6:
                continue
            if pod_id == "PA4_RANGE_PIN_15M" and (c["adx"] >= 45.0 or (is_l and c["h1_bull"]) or ((not is_l) and c["h1_bear"])):
                continue
            if pod_id == "P13_PDL_RETEST_30M" and c["d_bull"]:
                continue
            if _c8_is_l2_hostile_live("XAUTUSD", dirc, ctx):
                continue

            ex_key = "GOLD_SCALP_C8" if dec == "SCALP_ONLY" else "GOLD_BASE_C8"
            ex_cfg = C8_EX_CONFIGS[ex_key]
            epx = round(c_px + ((half_sp + 0.05) if is_l else -(half_sp + 0.05)), 2)
            raw_sw = ((epx - c["sw_extreme"]) if is_l else (c["sw_extreme"] - epx)) + 0.30 * c["tf_atr"]
            sl_d = round(max(ex_cfg["sl_min"], min(ex_cfg["sl_max"], max(raw_sw, ex_cfg["sl_atr_m"] * c["tf_atr"]))), 2)
            if pod_id == "PA2_TREND_PB_30M" and sl_d >= 30.0:
                continue

            scale = 1.00
            is_cntr_d = (is_l and c.get("d_bear")) or ((not is_l) and c.get("d_bull"))
            if c["p_align"] >= 0.515:
                scale += 0.25
            if c.get("er20", 0.0) >= 0.25:
                scale += 0.15
            if int(c.get("cofire_pods", 1)) >= 2:
                scale += 0.15
            if pod_id in ("PA1_SWEEP_15M", "PA3_BOS_DISP_30M", "P9_15M_CLIMAX_S"):
                scale += 0.15
            if c["utc_hr"] in (6, 8, 14, 23):
                scale += 0.10
            if is_cntr_d:
                scale *= 0.70
            if pod_id in ("PA5_COIL_BO_30M", "P8_15M_OTE_L"):
                scale *= 0.75
            if c.get("er20", 0.3) < 0.20 and c["p_align"] < 0.50:
                scale *= 0.80
            if (not is_cntr_d) and (c["p_align"] >= 0.515 or pod_id in ("PA1_SWEEP_15M", "PA3_BOS_DISP_30M")):
                scale *= 1.15
            scale = round(min(1.75, max(0.65, scale)), 2)
            ag_id = {"PA2_TREND_PB": "17:ATLAS", "PA1_SWEEP": "5:LEO", "PA4_RANGE_PIN": "9:ELENA", "PA3_BOS_DISP": "6:KAI", "PA5_COIL_BO": "28:COIL_BREAK", "P9_15M_CLIMAX": "31:CLIMAX_ZSCORE", "P8_15M_OTE": "2:ARTHUR", "P13_PDH_SWEEP_S": "34:PDH_TRAP", "P13_PDL_RETEST_S": "35:PDL_BREAK", "P15_HTF_VSA_CLIMAX_S": "36:VSA_CLIMAX_1H", "P16_4H_CONT_L": "37:WAVE_4H_BOS"}.get(arch, "17:ATLAS")

        else:
            # Exact `filter_btc_c8_v4` (BTC V4 Scaled Champion)
            if not (c["chop"] < 55.0 and c["utc_hr"] not in (0, 1, 11, 12, 13, 18, 22) and (c["dow"] != 6 or pod_id == "BTC_SW20_1h_S") and c["vz"] < 3.0):
                continue
            ok_v2 = (
                pod_id in ("P15_VSA_CLIMAX_S_1H", "BTC_VSA_CLX_1h_L")
                or (pod_id == "BTC_SW20_1h_S" and (not c["d_bull"]) and c["utc_hr"] >= 6)
                or (pod_id == "PA3_BOS_DISP_30M" and dirc == "SHORT" and c["h4_bear"] and c["d_bear"] and c["adx"] >= 24.0 and c["utc_hr"] >= 6)
                or (pod_id == "PA1_SWEEP_30M" and dirc == "SHORT")
                or (pod_id == "P8_15M_OTE_L")
            )
            is_1h_bos = (pod_id == "PA3_BOS_DISP_1H" and dirc == "SHORT" and c["d_bear"] and c["adx"] >= 25.0)
            ok_v3 = (ok_v2 or is_1h_bos) and (not (pod_id == "BTC_SW20_1h_S" and c["h4_bear"])) and (not (pod_id == "PA3_BOS_DISP_30M" and c["adx"] < 28.0)) and (c["p_align"] >= 0.470)
            keep_btc = False
            if ok_v3:
                if pod_id == "P8_15M_OTE_L" and (not c["d_bull"]):
                    keep_btc = False
                else:
                    keep_btc = True
            else:
                if pod_id == "PA3_BOS_DISP_15M" and dirc == "SHORT" and c["d_bear"] and c["p_align"] >= 0.48:
                    keep_btc = True
                elif pod_id == "PA5_COIL_BO_30M" and dirc == "SHORT" and c["d_bear"] and c["p_align"] >= 0.48:
                    keep_btc = True
                elif pod_id == "PA2_TREND_PB_30M" and dirc == "LONG" and c["d_bull"] and c["er20"] >= 0.25 and c["chop"] < 52.0 and c["p_align"] >= 0.50:
                    keep_btc = True
            if not keep_btc or _c8_is_l2_hostile_live("BTCUSD", dirc, ctx):
                continue

            slip = round(max(0.50, 0.000015 * c_px), 2)
            epx = round(c_px + ((half_sp + slip) if is_l else -(half_sp + slip)), 2)
            ex_cfg = C8_EX_CONFIGS["BTC_SWING_V4"]
            raw_sw = ((epx - c["sw_extreme"]) if is_l else (c["sw_extreme"] - epx)) + 0.30 * c["tf_atr"]
            sl_d = round(max(round(0.0065 * epx, 2), min(round(0.0200 * epx, 2), max(raw_sw, ex_cfg["sl_atr_m"] * c["tf_atr"]))), 2)

            scale = 1.00
            sl_pct = sl_d / max(epx, 1e-6)
            if sl_pct >= 0.014:
                scale += 0.25
            if c["p_align"] >= 0.505:
                scale += 0.20
            if c.get("er20", 0.0) >= 0.28:
                scale += 0.15
            if c["utc_hr"] in (2, 3, 10, 14, 16, 17, 20, 21, 23):
                scale += 0.15
            if (is_l and c.get("d_bull")) or ((not is_l) and c.get("d_bear")):
                scale += 0.10
            if sl_pct < 0.0085:
                scale *= 0.80
            scale = round(min(1.65, max(0.80, scale)), 2)
            ex_key = "BTC_SWING_V4"
            ag_id = {"PA1_SWEEP": "5:LEO", "PA2_TREND_PB": "2:ARTHUR", "PA3_BOS_DISP": "6:KAI", "PA5_COIL_BO": "28:COIL_BREAK", "P8_15M_OTE": "2:ARTHUR", "P15_HTF_VSA_CLIMAX_S": "36:VSA_CLIMAX_1H", "BTC_VSA_CLX_L": "40:BTC_1H_CAPITULATION", "BTC_SW20_S": "41:BTC_1H_SW20_TRAP"}.get(c["arch"], "6:KAI")

        ex_c = C8_EX_CONFIGS[ex_key]
        epx_tk = round_symbol_tick(symbol, epx)
        sl_d_tk = round_symbol_tick(symbol, sl_d)
        s_m = 1.0 if is_l else -1.0
        init_sl_tk = round_symbol_tick(symbol, epx_tk - s_m * sl_d_tk)
        tp1_px = round_symbol_tick(symbol, epx_tk + s_m * float(ex_c["tp1_r"]) * sl_d_tk)
        tp2_px = round_symbol_tick(symbol, epx_tk + s_m * float(ex_c["tp2_r"]) * sl_d_tk)
        qualified.append({
            "symbol": symbol,
            "src": "PA",
            "pod_id": pod_id,
            "direction": dirc,
            "tf": c["tf"],
            "setup_agent": ag_id,
            "initiator": ag_id,
            "orig_agent": pod_id,
            "playbook": f"C8_PA:{c['regime_3']}:{pod_id}",
            "chosen_from": f"C8_PA_{symbol}",
            "member_profiles": [f"C8_{symbol}_CHAMP"],
            "vote_count": 6,
            "confirming_count": 12,
            "david_twins_wr": round(c["p_align"] * 100.0, 1),
            "david_twins_pf": 2.9,
            "c8_epx": epx_tk,
            "sl_price": init_sl_tk,
            "tp1_price": tp1_px,
            "tp2_price": tp2_px,
            "sl_dist": sl_d_tk,
            "exit_sd": sl_d_tk,
            "sl_tier": f"C8_{ex_key}",
            "is_c8_lifecycle": True,
            "c8_ex_key": ex_key,
            "c8_tf_atr": float(c["tf_atr"]),
            "c8_conv_scale": scale,
            "c8_p_align": round(c["p_align"], 4),
            "max_hold_mins": int(ex_c["max_hold_m"]),
            "max_hold_ext_mins": int(ex_c.get("max_hold_ext_m", ex_c["max_hold_m"])),
            "outer_tp_r": float(ex_c["tp2_r"]),
            "partials_spec": [
                {"name": "TP1", "r": float(ex_c["tp1_r"]), "frac": float(ex_c["tp1_w"]), "stop_r": 0.30, "is_final_tp": False},
                {"name": "TP2", "r": float(ex_c["tp2_r"]), "frac": round(1.0 - float(ex_c["tp1_w"]), 4), "stop_r": None, "is_final_tp": True},
            ],
            "sr_info": {"sr1h": float(ex_c["tp1_r"]), "sr_walls": [float(ex_c["tp1_r"]), float(ex_c["tp2_r"])], "outer_tp_r": float(ex_c["tp2_r"]), "tp_price": tp2_px},
        })

    if not qualified:
        return None
    qualified.sort(key=lambda x: str(x["pod_id"]))
    return qualified[0]


# ==============================================================================
# MULTI-BROKER 3-ASSET EXECUTION & LIFECYCLE CONTROLLER
# ==============================================================================
class UnifiedStrategyEngine:
    def compute_account_lots(
        self,
        acct: MultiBrokerAccountClient,
        symbol: str,
        entry_px: float,
        sl_dist: float,
        conv_scale: float = 1.0,
    ) -> Tuple[Any, float, float]:
        spec = PAIR_SPECS[symbol]
        pcfg = acct.get_pair_cfg(symbol)
        c_scale = max(0.50, min(2.25, float(conv_scale or 1.0)))

        if acct.broker_type == "DELTA":
            lot_size = spec["lot_size"]
            eff_lev = acct.get_effective_leverage(symbol)
            min_sl_floor = 0.50 if symbol == "XAUTUSD" else (45.0 if symbol == "BTCUSD" else 2.50)
            in_est = spec["maker_fee"] if acct.entry_order_mode == "MAKER_CHASER" else spec["taker_fee"]
            eff_sl = max(sl_dist, min_sl_floor) + (in_est + spec["taker_fee"]) * DELTA_GST_MULT * entry_px
            if acct.sizing_mode == "FIXED_LOT":
                lots = max(1, int(round(float(pcfg.get("lots", 100)))))
            elif acct.sizing_mode == "MAX_RISK_USD":
                # Strict flat risk cap (`Strict $5 Flat` mode): never exceeds `acct.risk_usd`
                risk_per_lot = max(eff_sl * lot_size, 1e-6)
                lots = int(math.floor((acct.risk_usd + 1e-9) / risk_per_lot))
                if lots < 1:
                    return 0, 0.0, 0.0
                if acct.liq_guard and entry_px > 0 and eff_lev >= 1 and acct.free_margin_usd > 0:
                    safe_notional = max(acct.free_margin_usd, 50.0) * float(eff_lev) * 0.85
                    max_safe_lots = int(safe_notional / max(entry_px * lot_size, 1e-6))
                    lots = min(lots, max_safe_lots)
                    if lots < 1:
                        return 0, 0.0, 0.0
            else:
                # Cycle-8 Conviction-Scaled Risk (`RISK_USD` mode: base `acct.risk_usd` * `conv_scale`)
                eff_risk_usd = float(acct.risk_usd) * c_scale
                qty = eff_risk_usd / max(eff_sl, 0.5)
                lots = max(1, int(round(qty / lot_size)))
                if acct.liq_guard and entry_px > 0 and eff_lev >= 1 and acct.free_margin_usd > 0:
                    safe_notional = max(acct.free_margin_usd, 50.0) * float(eff_lev) * 0.85
                    max_safe_lots = max(1, int(safe_notional / max(entry_px * lot_size, 1e-6)))
                    lots = min(lots, max_safe_lots)
            max_cap = 2000 if symbol == "BTCUSD" else 5000
            lots = min(lots, max_cap)
            unit_qty = round(lots * lot_size, 5)
            margin_usd = round((unit_qty * entry_px) / float(max(eff_lev, 1)), 2)
            return lots, unit_qty, margin_usd

        # Non-Delta Multi-Broker Sizing (FIXED_LOT, MAX_RISK_USD strict floor, or RISK_USD conviction-scaled)
        pv = float(pcfg.get("point_value", 1.0))
        eff_sl_pts = acct.get_effective_sl_pts(symbol, sl_dist, entry_px)
        if acct.sizing_mode == "FIXED_LOT":
            raw_lots = float(pcfg.get("lots", 1.0))
            if acct.broker_type == "MT5_API":
                lots: Any = max(0.01, round(raw_lots, 2))
            elif acct.broker_type in ("PICKMYTRADE", "TRADOVATE_API"):
                lots = max(1, int(round(raw_lots)))
            else:
                lots = max(1, int(round(raw_lots))) if raw_lots >= 1.0 and abs(raw_lots - round(raw_lots)) < 1e-6 else max(0.01, round(raw_lots, 2))
        elif acct.sizing_mode == "MAX_RISK_USD":
            # Strict floor: total SL dollar loss (lots * eff_sl_pts * pv) NEVER exceeds acct.risk_usd!
            raw_max = (acct.risk_usd + 1e-9) / max(eff_sl_pts * pv, 1e-6)
            if acct.broker_type == "MT5_API":
                lots = round(math.floor(raw_max * 100.0) / 100.0, 2)
                if lots < 0.01:
                    return 0, 0.0, 0.0
            else:
                lots = int(math.floor(raw_max))
                if lots < 1:
                    return 0, 0.0, 0.0
        else:
            raw = (acct.risk_usd * c_scale) / max(eff_sl_pts * pv, 1e-6)
            if acct.broker_type == "MT5_API":
                lots = max(0.01, round(raw, 2))
            else:
                lots = max(1, int(round(raw)))

        unit_qty = round(float(lots) * pv, 5)
        margin_usd = round(max(1.0, (unit_qty * entry_px) / float(max(acct.leverage, 1))), 2)
        return lots, unit_qty, margin_usd

    def _est_fee(self, acct: MultiBrokerAccountClient, symbol: str, qty_units: float, px: float, is_maker: bool = False, sides: int = 1) -> float:
        if acct.broker_type == "DELTA":
            spec = PAIR_SPECS[symbol]
            rate = spec["maker_fee"] if is_maker else spec["taker_fee"]
            return round(qty_units * px * rate * DELTA_GST_MULT * sides, 4)
        if acct.broker_type in ("PICKMYTRADE", "TRADOVATE_API"):
            return round(0.87 * abs(float(qty_units or 1.0)) * sides, 4)
        return 0.0

    def _est_roundtrip_fee(
        self,
        acct: MultiBrokerAccountClient,
        symbol: str,
        qty_units_or_lots: float,
        entry_px: float,
        exit_px: float,
        entry_is_maker: bool,
        exit_is_maker: bool,
    ) -> float:
        f_in = self._est_fee(acct, symbol, qty_units_or_lots, entry_px, is_maker=entry_is_maker, sides=1)
        f_out = self._est_fee(acct, symbol, qty_units_or_lots, exit_px, is_maker=exit_is_maker, sides=1)
        return round(f_in + f_out, 4)

    def on_tick(self, symbol: str, mid_px: float, tick_ts: Optional[int] = None):
        with HUB.lock:
            if HUB.engine_paused or HUB.pair_states.get(symbol) == "PAUSED":
                return
            m = HUB.markets.get(symbol)
            if m is not None:
                cur_sp = float(m.l2_depth.get("spread", PAIR_SPECS[symbol]["default_spread"]))
                if cur_sp > float(PAIR_SPECS[symbol]["max_spread"]):
                    return
            t_ctx = {"tick_ts": int(tick_ts)} if tick_ts is not None else None
            active_keys = [k for k in HUB.open_positions.keys() if k[1] == symbol]
            for k in active_keys:
                self.manage_position(k[0], symbol, mid_px, mid_px, mid_px, is_bar_close=False, ctx=t_ctx)

    def _gold_daily_cap_ok(self, acct: MultiBrokerAccountClient, bar_ts: int) -> bool:
        """Enforces MASTER_24H_ASIA_NY_PEAK max_daily_trades=9 and max_daily_loss_usd=$16.0 (scaled to account risk)."""
        utc_day = datetime.fromtimestamp(int(bar_ts), tz=timezone.utc).strftime("%Y-%m-%d")
        day_cnt = 0
        day_net = 0.0
        for tr in HUB.closed_trades:
            if tr.get("symbol") != "XAUTUSD" or tr.get("account_id") != acct.id:
                continue
            tr_utc_d = str(tr.get("date_utc") or "")
            if not tr_utc_d:
                ent_ist = str(tr.get("entry_time_ist") or "")
                if len(ent_ist) >= 16:
                    try:
                        dt_u = datetime.strptime(ent_ist[:16], "%Y-%m-%d %H:%M") - IST_OFFSET
                        tr_utc_d = dt_u.strftime("%Y-%m-%d")
                    except Exception:
                        tr_utc_d = str(tr.get("date_ist") or "")
            if tr_utc_d == utc_day:
                day_cnt += 1
                day_net += float(tr.get("net_pnl_usd") or 0.0)
        if day_cnt >= GOLD_MAX_DAILY_TRADES:
            return False
        risk_scale = max(1.0, float(acct.risk_usd or 5.0) / 5.0) if acct.sizing_mode in ("RISK_USD", "MAX_RISK_USD") else 1.0
        max_loss = GOLD_MAX_DAILY_LOSS_BASE_USD * risk_scale
        return day_net > -max_loss

    def on_bar_close(self, symbol: str, bar: Dict[str, Any]):
        with HUB.lock:
            m = HUB.markets[symbol]
            b_ts = int(bar.get("time", time.time()))
            is_fb = bool(bar.get("is_fallback", False))
            if (not is_fb) and m.cur_l2_samples and (m.cur_l2_min_ts == b_ts or m.cur_l2_min_ts == 0):
                m.finalize_l2_minute(b_ts)
            m.append_bar(bar)
            if HUB.engine_paused or HUB.pair_states.get(symbol) == "PAUSED":
                return

            c_px, h_px, l_px = float(bar["close"]), float(bar["high"]), float(bar["low"])
            active_keys = [k for k in HUB.open_positions.keys() if k[1] == symbol]
            has_v3_l2_open = any(not HUB.open_positions[k].get("is_c8_lifecycle") for k in active_keys)
            l2_agg = m.bar_l2_map.get(b_ts) or {}
            need_full_l2_ctx = has_v3_l2_open or (
                (not is_fb)
                and HUB.c8_enable_l2_coexec
                and bool(HUB.pair_allow_1m.get(symbol, True))
                and ((b_ts + 60) % 300 == 0)
                and bool(l2_agg.get("from_live_1s", False))
            )
            if need_full_l2_ctx:
                ctx = compute_symbol_context(symbol, bar_ts=b_ts)
                if ctx:
                    owen_score, safe_haven_ov = OWEN_FEED.get_owen_score(symbol)
                    htf_pack = compute_atlas_htf_and_liqbox(symbol, ctx, owen_score=owen_score)
                    ctx["owen_score"] = owen_score
                    ctx["safe_haven_ov"] = safe_haven_ov
                    ctx["atlas_daily_bias"] = htf_pack["daily_bias"]
                    ctx["htf_pack"] = htf_pack
                else:
                    owen_score, safe_haven_ov = 0.0, False
                    htf_pack = None
            else:
                owen_score, safe_haven_ov = 0.0, False
                htf_pack = None
                ctx = {
                    "bar_ts": b_ts,
                    "o": float(bar["open"]),
                    "h": h_px,
                    "l": l_px,
                    "c": c_px,
                    "spread": float(
                        bar.get("sp")
                        or l2_agg.get("spread")
                        or m.l2_depth.get("spread")
                        or PAIR_SPECS[symbol]["default_spread"]
                    ),
                    "imbalance": float(l2_agg.get("imbalance", m.l2_depth.get("imbalance", 0.0))),
                    "ratio": float(l2_agg.get("ratio", m.l2_depth.get("ratio", 1.0))),
                    "from_live_1s": bool(l2_agg.get("from_live_1s", False)),
                }

            # 1. Manage existing open positions on every closed 1m bar first
            for k in active_keys:
                self.manage_position(k[0], symbol, h_px, l_px, c_px, is_bar_close=True, ctx=ctx)

            # 2. Anti-Overtrading Guards:
            #    - Never open new entries on synthetic fallback bars (delayed official Delta 1m candle)
            #    - Never re-enter on the exact same 1m bar that just closed a trade
            if is_fb or m.last_close_bar_ts == b_ts or not ctx:
                return

            flat_accounts = [
                a for a in HUB.accounts
                if a.mode != "PAUSED"
                and a.get_pair_cfg(symbol).get("enabled", False)
                and (a.id, symbol) not in HUB.open_positions
                and (symbol != "XAUTUSD" or self._gold_daily_cap_ok(a, b_ts))
            ]
            if not flat_accounts:
                return

            # Priority 1 (Cycle-8 Primary Engine): Pure Multi-TF PA + Frozen Next-Candle ML + L2 Hostility Veto
            # Evaluates strictly at completed 15m / 30m / 1h / 4h boundaries (`(b_ts + 60) % 900 == 0`).
            sig = evaluate_c8_pure_pa_signal(symbol, b_ts, c_px, ctx)

            # Priority 2 (Cycle-8 Co-Executed Real-L2 Sleeve `V3_L2`):
            # Fires ONLY when authentic live 1s L2 book is active (`from_live_1s == True`), strictly on discrete
            # 5m+ boundaries (`(b_ts + 60) % 300 == 0`, NEVER 1m rolling!), requiring `vote_count >= 5`.
            utc_day = datetime.fromtimestamp(int(b_ts), tz=timezone.utc).strftime("%Y-%m-%d")
            can_eval_l2 = (
                sig is None
                and HUB.c8_enable_l2_coexec
                and bool(HUB.pair_allow_1m.get(symbol, True))
                and htf_pack is not None
                and bool(ctx.get("from_live_1s", False))
                and ((b_ts + 60) % 300 == 0)
                and ((b_ts + 60) >= m.cooldown_until_ts)
                and (b_ts >= m.c8_l2_sl_until)
                and (int(m.c8_day_sls_l2.get(utc_day, 0)) < 2)
                and (
                    symbol != "XAUTUSD"
                    or (int(m.c8_day_l2_trades.get(utc_day, 0)) < 7 and (b_ts - m.c8_last_l2_any_ts) >= 300)
                )
            )
            if can_eval_l2:
                owen_veto_lim = 1.65 if symbol == "BTCUSD" else 1.45

                # 2A: 17:ATLAS 30m Base-Launch Engulfing at :29 / :59
                if htf_pack["atlas_30m_sig"] is not None:
                    asig = htf_pack["atlas_30m_sig"]
                    a_long = asig["direction"] == "LONG"
                    atlas_vetoed = False
                    if symbol == "XAUTUSD":
                        if (not a_long) and safe_haven_ov:
                            atlas_vetoed = True
                    else:
                        if (a_long and owen_score <= -owen_veto_lim) or ((not a_long) and owen_score >= owen_veto_lim):
                            atlas_vetoed = True
                    pod_l2 = str(asig.get("playbook") or "17:ATLAS")
                    if (not atlas_vetoed) and (b_ts - int(m.c8_last_l2_pod_ts.get(pod_l2, 0))) >= 900:
                        sig = {
                            "symbol": symbol,
                            "src": "V3_L2",
                            "pod_id": pod_l2,
                            "direction": asig["direction"],
                            "tf": "30m",
                            "setup_agent": "17:ATLAS",
                            "initiator": "17:ATLAS",
                            "orig_agent": "17:ATLAS",
                            "playbook": asig["playbook"],
                            "chosen_from": "PORT5061_C8_L2_ATLAS_30M",
                            "member_profiles": ["C8_V3_L2_COEXEC"],
                            "vote_count": 5,
                            "confirming_count": 11,
                            "david_twins_wr": 70.0,
                            "david_twins_pf": 2.5,
                            "sl_dist": asig["sl_dist"],
                            "exit_sd": asig["sl_dist"],
                            "sl_tier": "ATLAS_30M_STRUCT",
                            "is_c8_lifecycle": False,
                            "is_atlas": True,
                            "is_liq_box": False,
                            "liq_target_px": None,
                            "box_mid_px": None,
                            "max_hold_mins": 360,
                            "partials_spec": [],
                            "sr_info": {
                                "sr1h": 2.0,
                                "sr_walls": [2.0, 3.0],
                                "outer_tp_r": round(abs(asig["tp_price"] - c_px) / max(asig["sl_dist"], 1e-6), 2),
                                "tp_price": asig["tp_price"],
                            },
                        }

                # 2B: Verified 16-Agent + Frozen DAVID k-NN + Live L2 Desk (5m+ only, >= 5 votes)
                if sig is None:
                    cand_desk = None
                    if symbol == "XAUTUSD":
                        cand_desk = evaluate_gold_signal(ctx)
                    elif symbol == "BTCUSD":
                        cand_desk = evaluate_btc_signal(ctx)
                    elif symbol == "ETHUSD":
                        if int(ctx["utc_hr"]) not in (10, 22):
                            cand_desk = evaluate_eth_signal(ctx)

                    if (
                        cand_desk is not None
                        and str(cand_desk.get("tf", "5m")) != "1m"
                        and int(cand_desk.get("vote_count", 0)) >= 5
                    ):
                        pod_l2 = str(cand_desk.get("playbook") or cand_desk.get("setup_agent") or "L2_DESK")
                        d_long = cand_desk["direction"] == "LONG"
                        desk_ok = (b_ts - int(m.c8_last_l2_pod_ts.get(pod_l2, 0))) >= 900
                        if desk_ok and symbol == "XAUTUSD":
                            if d_long and htf_pack["active_d_star_bear"] and (htf_pack["active_d_bear_high"] - c_px) <= 12.0:
                                desk_ok = False
                            elif (not d_long) and htf_pack["active_d_hammer_bull"] and (c_px - htf_pack["active_d_bull_low"]) <= 12.0:
                                desk_ok = False
                        if desk_ok and blocked_by_round_wall(symbol, c_px, d_long):
                            desk_ok = False
                        if desk_ok:
                            ag_n = str(cand_desk.get("setup_agent", ""))
                            pb_n = str(cand_desk.get("playbook", ""))
                            if symbol == "XAUTUSD":
                                is_fast_sc = (cand_desk["tf"] in ("1m", "5m")) and not any(x in ag_n for x in ("JUDAS", "NINA", "MAYA", "2H_SWEEP"))
                                if is_fast_sc and ((d_long and owen_score <= -owen_veto_lim) or ((not d_long) and owen_score >= owen_veto_lim)):
                                    desk_ok = False
                                elif (not is_fast_sc) and (not d_long) and safe_haven_ov:
                                    desk_ok = False
                            elif symbol == "BTCUSD":
                                is_pb_sw = any(x in (ag_n + " " + pb_n) for x in ("JUDAS", "TRAP", "NINA", "MAYA", "24H_BTC"))
                                if (not is_pb_sw) and ((d_long and owen_score <= -owen_veto_lim) or ((not d_long) and owen_score >= owen_veto_lim)):
                                    desk_ok = False
                            else:
                                is_pb_sw = any(x in (ag_n + " " + pb_n) for x in ("LEO", "NINA", "MAYA", "TRAP", "SWEEP", "ABSORPTION", "CVD"))
                                if (not is_pb_sw) and ((d_long and owen_score <= -owen_veto_lim) or ((not d_long) and owen_score >= owen_veto_lim)):
                                    desk_ok = False
                        if desk_ok:
                            enrich_desk_liq_magnet(symbol, cand_desk, ctx, htf_pack["datr"])
                            s_m_d = 1.0 if d_long else -1.0
                            ex_sd_d = float(cand_desk["exit_sd"])
                            raw_htf = htf_pack["next_htf_res"] if d_long else htf_pack["next_htf_sup"]
                            min_mult = 4.8 if symbol == "XAUTUSD" else 5.5
                            fb_mult = 6.5 if symbol == "XAUTUSD" else 8.5
                            min_tp = c_px + s_m_d * min_mult * ex_sd_d
                            if (d_long and raw_htf < min_tp) or ((not d_long) and raw_htf > min_tp):
                                raw_htf = c_px + s_m_d * fb_mult * ex_sd_d
                            htf_tp_px = front_run_htf_target(symbol, raw_htf, cand_desk["direction"])
                            cand_desk.setdefault("sr_info", {})["tp_price"] = htf_tp_px
                            cand_desk["outer_tp_r"] = round(abs(htf_tp_px - c_px) / max(ex_sd_d, 1e-6), 2)
                            cand_desk["src"] = "V3_L2"
                            cand_desk["pod_id"] = pod_l2
                            cand_desk["is_c8_lifecycle"] = False
                            cand_desk["is_atlas"] = False
                            cand_desk["is_liq_box"] = False
                            sig = cand_desk

                # 2C: Standalone 5-Rule Consolidation Liquidity-Box Sniper (5m closes, >= 5 votes)
                if sig is None and htf_pack["liq_sig"] is not None:
                    ls = htf_pack["liq_sig"]
                    pod_l2 = str(ls.get("playbook") or "5RULE_LIQ_BOX")
                    l_long = ls["direction"] == "LONG"
                    liq_ok = (not blocked_by_round_wall(symbol, c_px, l_long)) and ((b_ts - int(m.c8_last_l2_pod_ts.get(pod_l2, 0))) >= 900)
                    if symbol == "XAUTUSD" and (not l_long) and safe_haven_ov:
                        liq_ok = False
                    if (l_long and owen_score <= -owen_veto_lim) or ((not l_long) and owen_score >= owen_veto_lim):
                        liq_ok = False
                    if liq_ok:
                        sig = {
                            "symbol": symbol,
                            "src": "V3_L2",
                            "pod_id": pod_l2,
                            "direction": ls["direction"],
                            "tf": ls["tf"],
                            "setup_agent": ls["setup_agent"],
                            "initiator": "5:LEO",
                            "orig_agent": ls["setup_agent"],
                            "playbook": ls["playbook"],
                            "chosen_from": "PORT5061_C8_L2_LIQ_BOX",
                            "member_profiles": ["C8_V3_L2_COEXEC"],
                            "vote_count": 6,
                            "confirming_count": 12,
                            "david_twins_wr": 72.0,
                            "david_twins_pf": 2.8,
                            "sl_dist": ls["sl_dist"],
                            "exit_sd": ls["exit_sd"],
                            "sl_tier": "5RULE_LIQ_BOX",
                            "is_c8_lifecycle": False,
                            "is_atlas": False,
                            "is_liq_box": True,
                            "liq_target_px": ls.get("liq_target_px"),
                            "box_mid_px": ls.get("box_mid_px"),
                            "max_hold_mins": 360,
                            "partials_spec": [],
                            "sr_info": {
                                "sr1h": 2.4,
                                "sr_walls": [2.4, 3.4],
                                "outer_tp_r": round(abs(ls["tp_price"] - c_px) / max(ls["exit_sd"], 1e-6), 2),
                                "tp_price": ls["tp_price"],
                            },
                        }

            if sig:
                sig["sl_dist"] = round_symbol_tick(symbol, float(sig["sl_dist"]))
                sig["exit_sd"] = round_symbol_tick(symbol, float(sig.get("exit_sd") or sig["sl_dist"]))
                if not sig.get("is_c8_lifecycle"):
                    # Co-Executed V3_L2 runner uses tick-exact front-run outer TP (no half-cut)
                    sig["partials_spec"] = []
                    if sig.get("sr_info") and sig["sr_info"].get("tp_price"):
                        ft_tp = front_run_htf_target(symbol, float(sig["sr_info"]["tp_price"]), sig["direction"])
                        sig["sr_info"]["tp_price"] = ft_tp
                        if not sig.get("outer_tp_r") and ft_tp > 0:
                            sig["outer_tp_r"] = round(abs(ft_tp - c_px) / max(float(sig["exit_sd"]), 1e-6), 2)
                    pod_used = str(sig.get("pod_id") or sig.get("playbook") or sig.get("setup_agent") or "L2")
                    m.c8_last_l2_any_ts = b_ts
                    m.c8_last_l2_pod_ts[pod_used] = b_ts
                    m.c8_day_l2_trades[utc_day] = int(m.c8_day_l2_trades.get(utc_day, 0)) + 1
                    HUB.save_runtime_config()
                sig["bar_ts"] = b_ts + 60
                pat_cd_s = int(sig.get("pattern_cd_secs", 0) or 0)
                if pat_cd_s > 0:
                    m.specialist_cd_until[f"{sig['orig_agent']}|{sig['tf']}"] = b_ts + pat_cd_s
                    HUB.save_runtime_config()
                self.dispatch_entry_parallel(sig, flat_accounts, c_px)

    def dispatch_entry_parallel(self, sig: Dict[str, Any], accounts: List[MultiBrokerAccountClient], ref_px: float):
        symbol = sig["symbol"]
        direction = sig["direction"]
        is_long = direction == "LONG"
        s_mult = 1.0 if is_long else -1.0
        sl_dist = round_symbol_tick(symbol, float(sig["sl_dist"]))
        exit_sd = round_symbol_tick(symbol, float(sig.get("exit_sd") or sl_dist))
        sr_info = sig["sr_info"]
        conv_scale = float(sig.get("c8_conv_scale", 1.0) or 1.0)

        # Canonical shared chart reference levels for ALL DELTA accounts:
        # Live Delta #1, Live Delta #2, and Paper Delta all share the exact same Preset SL, Preset TP1, Preset TP2 & Trailing SL!
        chart_entry_px = round_symbol_tick(symbol, float(sig.get("c8_epx") or ref_px))
        chart_init_sl = round_symbol_tick(symbol, float(sig.get("sl_price") or (chart_entry_px - s_mult * sl_dist)))
        partials_spec = list(sig.get("partials_spec") or [])
        chart_tp1_px = 0.0
        chart_tp2_px = 0.0
        if partials_spec:
            chart_tp1_px = round_symbol_tick(
                symbol,
                float(sig.get("tp1_price") or (chart_entry_px + s_mult * float(partials_spec[0]["r"]) * exit_sd)),
            )
            chart_tp2_px = round_symbol_tick(
                symbol,
                float(sig.get("tp2_price") or (chart_entry_px + s_mult * float(partials_spec[-1]["r"]) * exit_sd)),
            )
        raw_outer_tp = (
            float(sr_info.get("tp_price") or 0.0)
            if sr_info.get("tp_price")
            else (
                front_run_htf_target(symbol, chart_entry_px + s_mult * float(sig["outer_tp_r"]) * exit_sd, direction)
                if sig.get("outer_tp_r")
                else 0.0
            )
        )
        chart_outer_tp_px = chart_tp2_px if chart_tp2_px > 0 else (round_symbol_tick(symbol, raw_outer_tp) if raw_outer_tp > 0 else 0.0)

        def _open_for_account(acct: MultiBrokerAccountClient):
            pcfg = acct.get_pair_cfg(symbol)
            if not pcfg.get("enabled", True):
                return
            is_delta_acct = (acct.broker_type == "DELTA")
            lots, unit_qty, margin_usd = self.compute_account_lots(
                acct, symbol, chart_entry_px if is_delta_acct else ref_px, sl_dist, conv_scale=conv_scale
            )
            b_sym = pcfg["symbol"]
            if float(lots) <= 0:
                eff_sl_skip = acct.get_effective_sl_pts(symbol, sl_dist, ref_px)
                one_lot_risk = round(eff_sl_skip * float(pcfg.get("point_value", 1.0)), 2)
                HUB.record_dispatch_log(
                    acct, "SKIP_MAX_RISK", b_sym, 0.0, False, 0,
                    f"Skipped: 1 lot SL (${one_lot_risk:.2f} @ {eff_sl_skip:.2f} pts) > Max Risk ${acct.risk_usd:.2f}"
                )
                return

            entry_is_maker = False
            maker_frac = 0.0
            inflight_key = (acct.id, symbol)
            if is_delta_acct and acct.is_live_authenticated:
                with HUB.lock:
                    HUB.opening_inflight[inflight_key] = time.time()
            try:
                if is_delta_acct:
                    acct.ensure_leverage(symbol)
                    if acct.is_live_authenticated:
                        acct.sweep_residual_orders(symbol, sweep_ctx="PRE_ENTRY")
                    res = acct.place_entry_order(symbol, direction, lots, ref_px)
                    if not res.get("success"):
                        HUB.record_dispatch_log(acct, "OPEN", b_sym, float(lots), False, 0, str(res.get("error", "Unknown")))
                        HUB.send_telegram_async(
                            f"⚠️ <b>ORDER REJECTED ({symbol})</b>\nAccount: {acct.label}\nError: {res.get('error', 'Unknown')}",
                            kind="error",
                        )
                        return
                    if res.get("partial_entry_lots"):
                        lots = int(res["partial_entry_lots"])
                        unit_qty = round(lots * PAIR_SPECS[symbol]["lot_size"], 5)
                    entry_is_maker = bool(res.get("entry_is_maker", False))
                    maker_frac = float(res.get("maker_frac", 1.0 if entry_is_maker else 0.0))
                    fill_raw = (res.get("result") or {}).get("average_fill_price") if isinstance(res.get("result"), dict) else None
                    default_paper_px = chart_entry_px if not acct.is_live_authenticated else round_symbol_tick(symbol, ref_px)
                    fill_px = round_symbol_tick(symbol, float(fill_raw)) if (fill_raw and float(fill_raw) > 0) else default_paper_px
                    role_tag = "MAKER" if entry_is_maker else "TAKER"
                    HUB.record_dispatch_log(
                        acct, "OPEN", b_sym, float(lots), True, 200 if acct.is_live_authenticated else 0,
                        f"{'[LIVE]' if acct.is_live_authenticated else '[PAPER]'} DELTA {role_tag} {direction} {lots} @ ${fill_px:.2f}"
                    )
                else:
                    tp_dist_open = float(sr_info.get("tp_dist") or 0.0)
                    if partials_spec:
                        tp_dist_open = round(float(partials_spec[-1]["r"]) * exit_sd, 2)
                    elif tp_dist_open <= 0 and sr_info.get("tp_price"):
                        tp_dist_open = round(abs(float(sr_info["tp_price"]) - ref_px), 2)
                    elif tp_dist_open <= 0:
                        tp_dist_open = round(exit_sd * 2.5, 2)

                    res = acct.dispatch_broker_action(
                        "OPEN", symbol, direction, float(lots), ref_px, sl_dist, tp_dist_open,
                        trail_offset=-sl_dist, reason=sig.get("setup_agent", "SIGNAL"),
                    )
                    if acct.is_live_authenticated and not res.get("success"):
                        return
                    fill_px = round_symbol_tick(symbol, ref_px)

                if is_delta_acct:
                    init_sl = chart_init_sl
                    tk_sym = float(pcfg.get("tick_size") or 0.01)
                    if acct.is_live_authenticated:
                        if is_long and init_sl >= fill_px:
                            init_sl = round_symbol_tick(symbol, fill_px - 2.0 * tk_sym)
                        elif (not is_long) and init_sl <= fill_px:
                            init_sl = round_symbol_tick(symbol, fill_px + 2.0 * tk_sym)
                    anchor_px = chart_entry_px
                else:
                    init_sl = round_symbol_tick(symbol, fill_px - s_mult * sl_dist)
                    anchor_px = fill_px

                # Build shared Preset TP orders (`TP1` + `TP2` on Cycle-8 PA, or `Outer TP` on V3_L2)
                active_partials: List[Dict[str, Any]] = []
                tp_order_ids: List[Any] = []
                is_mt5 = acct.broker_type == "MT5_API"

                if is_delta_acct and partials_spec:
                    int_lots = max(1, int(round(float(lots))))
                    if int_lots >= 2 and len(partials_spec) >= 2:
                        tp1_spec = partials_spec[0]
                        tp2_spec = partials_spec[-1]
                        tp1_lots = max(1, min(int_lots - 1, int(round(int_lots * float(tp1_spec["frac"])))))
                        tp2_lots = int_lots - tp1_lots
                        oid1 = acct.place_maker_tp_order(symbol, direction, tp1_lots, chart_tp1_px)
                        if oid1:
                            tp_order_ids.append(oid1)
                        active_partials.append({
                            "name": str(tp1_spec.get("name") or "TP1"),
                            "r": float(tp1_spec["r"]),
                            "lots": tp1_lots,
                            "px": chart_tp1_px,
                            "stop_r": tp1_spec.get("stop_r", 0.30),
                            "is_final_tp": False,
                            "done": False,
                            "order_id": oid1,
                        })
                        oid2 = acct.place_maker_tp_order(symbol, direction, tp2_lots, chart_tp2_px)
                        if oid2:
                            tp_order_ids.append(oid2)
                        active_partials.append({
                            "name": str(tp2_spec.get("name") or "TP2"),
                            "r": float(tp2_spec["r"]),
                            "lots": tp2_lots,
                            "px": chart_tp2_px,
                            "stop_r": None,
                            "is_final_tp": True,
                            "done": False,
                            "order_id": oid2,
                        })
                    else:
                        # 1-lot Delta trade: place resting Preset TP at shared `chart_tp2_px` (and track `chart_tp1_px` for +0.30R SL lock)
                        tp2_spec = partials_spec[-1]
                        oid2 = acct.place_maker_tp_order(symbol, direction, int_lots, chart_tp2_px)
                        if oid2:
                            tp_order_ids.append(oid2)
                        active_partials.append({
                            "name": str(tp2_spec.get("name") or "TP2"),
                            "r": float(tp2_spec["r"]),
                            "lots": int_lots,
                            "px": chart_tp2_px,
                            "stop_r": None,
                            "is_final_tp": True,
                            "done": False,
                            "order_id": oid2,
                        })
                elif partials_spec:
                    min_unit = 0.01 if is_mt5 else 1.0
                    can_split = (float(lots) >= 0.02) if is_mt5 else (float(lots) > 1.0)
                    if can_split:
                        rem_alloc = float(lots)
                        for idx_p, p in enumerate(partials_spec):
                            is_last_p = (idx_p == len(partials_spec) - 1) or bool(p.get("is_final_tp"))
                            if is_last_p:
                                p_lots = round(rem_alloc, 2) if is_mt5 else float(int(round(rem_alloc)))
                            elif is_mt5:
                                p_lots = min(round(float(lots) * float(p["frac"]), 2), round(max(0.0, rem_alloc - min_unit), 2))
                            else:
                                p_lots = min(float(int(round(float(lots) * float(p["frac"])))), max(0.0, rem_alloc - 1.0))
                            if p_lots >= min_unit:
                                rem_alloc = round(rem_alloc - p_lots, 4)
                                tp_px_i = round_symbol_tick(symbol, anchor_px + s_mult * float(p["r"]) * exit_sd)
                                active_partials.append({
                                    "name": p["name"],
                                    "r": float(p["r"]),
                                    "lots": fmt_qty_json(p_lots),
                                    "px": tp_px_i,
                                    "stop_r": p.get("stop_r"),
                                    "is_final_tp": is_last_p,
                                    "done": False,
                                    "order_id": None,
                                })

                if is_delta_acct:
                    tp_display_px = chart_outer_tp_px
                    tp1_saved_px = chart_tp1_px
                    tp2_saved_px = chart_tp2_px if chart_tp2_px > 0 else chart_outer_tp_px
                else:
                    tp1_saved_px = round_symbol_tick(symbol, anchor_px + s_mult * float(partials_spec[0]["r"]) * exit_sd) if partials_spec else 0.0
                    tp2_saved_px = round_symbol_tick(symbol, anchor_px + s_mult * float(partials_spec[-1]["r"]) * exit_sd) if partials_spec else round_symbol_tick(symbol, raw_outer_tp) if raw_outer_tp > 0 else 0.0
                    tp_display_px = tp2_saved_px

                tp_dist_saved = round(abs(float(tp_display_px) - anchor_px), 2) if tp_display_px else round(exit_sd * 2.5, 2)

                if is_delta_acct and not active_partials and tp_display_px > 0:
                    oid = acct.place_maker_tp_order(symbol, direction, lots, tp_display_px)
                    if oid:
                        tp_order_ids.append(oid)

                spec = PAIR_SPECS[symbol]
                in_rate = (maker_frac * spec["maker_fee"]) + ((1.0 - maker_frac) * spec["taker_fee"])
                fee_be_pts = (((spec["taker_fee"] * 2.0) * DELTA_GST_MULT * chart_entry_px) + (0.04 * sl_dist)) if is_delta_acct else 0.0
                if is_delta_acct:
                    entry_fee = round(unit_qty * fill_px * in_rate * DELTA_GST_MULT, 4)
                else:
                    entry_fee = self._est_fee(acct, symbol, float(lots), fill_px, is_maker=entry_is_maker, sides=1)

                ent_epoch = int(sig.get("bar_ts") or time.time())
                pos_obj: Dict[str, Any] = {
                    "id": int(time.time() * 1000) % 1000000,
                    "account_id": acct.id,
                    "account_label": acct.label,
                    "broker_type": acct.broker_type,
                    "broker_symbol": b_sym,
                    "sizing_mode": acct.sizing_mode,
                    "entry_is_maker": entry_is_maker,
                    "maker_frac": maker_frac,
                    "point_value": float(pcfg["point_value"]),
                    "tick_size": float(pcfg["tick_size"]),
                    "symbol": symbol,
                    "src": str(sig.get("src") or "PA"),
                    "pod_id": str(sig.get("pod_id") or sig.get("orig_agent") or sig["setup_agent"]),
                    "direction": direction,
                    "tf": sig["tf"],
                    "setup_agent": sig["setup_agent"],
                    "initiator": sig.get("initiator", sig["setup_agent"]),
                    "orig_agent": sig["orig_agent"],
                    "playbook": sig["playbook"],
                    "chosen_from": sig.get("chosen_from", ""),
                    "member_profiles": list(sig.get("member_profiles", [])),
                    "david_twins_wr": float(sig.get("david_twins_wr", 0.0)),
                    "david_twins_pf": float(sig.get("david_twins_pf", 0.0)),
                    "is_c8_lifecycle": bool(sig.get("is_c8_lifecycle", False)),
                    "c8_ex_key": str(sig.get("c8_ex_key") or ""),
                    "c8_tf_atr": float(sig.get("c8_tf_atr") or sl_dist),
                    "c8_conv_scale": conv_scale,
                    "c8_p_align": float(sig.get("c8_p_align", 0.0)),
                    "tp1_filled": False,
                    "peak_px": chart_entry_px if is_delta_acct else fill_px,
                    "eth_pre_sl_cut": bool(sig.get("eth_pre_sl_cut", False)),
                    "fast_24h_be": bool(sig.get("fast_24h_be", False)),
                    "pattern_cd_secs": int(sig.get("pattern_cd_secs", 0) or 0),
                    "outer_tp_r": float(sig.get("outer_tp_r", 0.0) or 0.0),
                    "sl_tier": sig["sl_tier"],
                    "is_atlas": bool(sig.get("is_atlas", sig.get("setup_agent") == "17:ATLAS")),
                    "is_liq_box": bool(sig.get("is_liq_box", False)),
                    "liq_target_px": sig.get("liq_target_px"),
                    "box_mid_px": sig.get("box_mid_px"),
                    "liq_touched_min": -1,
                    "box_hugged": False,
                    "chart_entry_price": chart_entry_px if is_delta_acct else fill_px,
                    "entry_price": fill_px,
                    "current_price": fill_px,
                    "init_sl": init_sl,
                    "cur_sl": init_sl,
                    "sl_price": init_sl,
                    "tp1_price": tp1_saved_px,
                    "tp2_price": tp2_saved_px,
                    "tp_price": tp_display_px,
                    "sl_dist": sl_dist,
                    "tp_dist": tp_dist_saved,
                    "exit_sd": exit_sd,
                    "fee_be_pts": fee_be_pts,
                    "lots": fmt_qty_json(lots),
                    "initial_lots": fmt_qty_json(lots),
                    "unit_qty": unit_qty,
                    "leverage": acct.get_effective_leverage(symbol),
                    "margin_usd": margin_usd,
                    "entry_ts": ent_epoch,
                    "entry_time_ist": fmt_ist_datetime(ent_epoch),
                    "date_ist": fmt_ist_date(ent_epoch),
                    "date_utc": datetime.fromtimestamp(ent_epoch, tz=timezone.utc).strftime("%Y-%m-%d"),
                    "hold_mins": 0,
                    "max_hold_mins": int(sig["max_hold_mins"]),
                    "max_hold_ext_mins": int(sig.get("max_hold_ext_mins", sig["max_hold_mins"])),
                    "peak_fav": 0.0,
                    "peak_bar": 0,
                    "stage": 0,
                    "stall_locked": False,
                    "stage_reason": "STOP_LOSS",
                    "sr_partial_done": False,
                    "rev_partial_done": False,
                    "active_partials": active_partials,
                    "realized_gross_usd": 0.0,
                    "realized_fee_usd": 0.0,
                    "partial_tags": [],
                    "fee_usd": round(entry_fee, 2),
                    "unrealized_pnl_usd": 0.0,
                    "r_multiple": 0.0,
                    "sl_order_id": None,
                    "exchange_sl_price": None,
                    "sl_order_lots": lots,
                    "tp_order_ids": tp_order_ids,
                    "sr1h": float(sr_info.get("sr1h", 1.0)),
                    "sr_walls": list(sr_info.get("sr_walls", [])),
                }

                if is_delta_acct:
                    acct.sync_exchange_sl(symbol, direction, lots, init_sl, pos_obj)
                else:
                    pos_obj["exchange_sl_price"] = init_sl

                with HUB.lock:
                    HUB.open_positions[(acct.id, symbol)] = pos_obj
                    HUB.opening_inflight.pop(inflight_key, None)
                    HUB.save_runtime_config()
            finally:
                if is_delta_acct and acct.is_live_authenticated:
                    with HUB.lock:
                        HUB.opening_inflight.pop(inflight_key, None)

            print(
                f"[👑 ENTRY {symbol} -> {acct.broker_type}:{b_sym}] Account={acct.label} | {direction} {lots} Lots @ ${fill_px:.2f} "
                f"| Shared_SL=${init_sl:.2f} | TP1=${tp1_saved_px:.2f} | TP2=${tp2_saved_px:.2f} | Pod={sig.get('pod_id', sig['setup_agent'])}"
            )
            return {
                "acct": acct,
                "b_sym": b_sym,
                "lots": fmt_qty_json(lots),
                "fill_px": fill_px,
                "init_sl": init_sl,
                "tp1_price": tp1_saved_px,
                "tp_price": tp_display_px,
            }

        def _fanout_and_notify_open():
            futs = [HUB.executor.submit(_open_for_account, acct) for acct in accounts]
            opened_items = []
            for fut in futs:
                try:
                    res_item = fut.result(timeout=12.0)
                    if res_item and HUB.account_matches_telegram_scope(res_item["acct"]):
                        opened_items.append(res_item)
                except Exception:
                    pass
            if not opened_items:
                return
            def_item = opened_items[0]
            def_acct = def_item["acct"]
            order_mode_lbl = "DELTA LIVE ORDER" if def_acct.is_live_authenticated else "DELTA PAPER ORDER"
            side_word = "BUY" if direction == "LONG" else "SELL"
            exec_dot = "🟢" if direction == "LONG" else "🔴"
            tp1_val = float(def_item.get("tp1_price") or 0.0)
            tp2_val = float(def_item.get("tp_price") or 0.0)
            if tp1_val > 0 and tp2_val > 0:
                tp_str = f"TP1 ${tp1_val:,.2f} · TP2 ${tp2_val:,.2f}"
            elif tp2_val > 0:
                tp_str = f"${tp2_val:,.2f}"
            else:
                tp_str = "Trailing Runner"
            lots_val = def_item["lots"]
            risk_str = f"${def_acct.risk_usd:,.2f}" if def_acct.sizing_mode in ("RISK_USD", "MAX_RISK_USD") else f"Fixed {lots_val} Lots"
            j_url = ENV_CFG["PUBLIC_JOURNAL_URL"]

            msg = (
                f"🧠 <b>AGENTIC BRAIN • {order_mode_lbl}</b>\n\n"
                f"{exec_dot} <b>{side_word} ORDER EXECUTED</b>\n"
                f"{TG_DIVIDER}\n"
                f"📌 <b>Asset:</b> <code>{symbol}</code>\n"
                f"🎯 <b>Direction:</b> <code>{side_word}</code>\n"
                f"🤖 <b>Pod / Agent:</b> <code>{sig.get('pod_id', sig['setup_agent'])} ({sig['tf']})</code>\n"
                f"💵 <b>Entry Price:</b> <code>${def_item['fill_px']:,.2f}</code>\n"
                f"🛑 <b>Shared Preset SL:</b> <code>${def_item['init_sl']:,.2f}</code>\n"
                f"🎯 <b>Shared Preset TP:</b> <code>{tp_str}</code>\n"
                f"📦 <b>Lots:</b> <code>{lots_val} Lots</code>\n"
                f"⚡ <b>Leverage:</b> <code>{def_acct.get_effective_leverage(symbol)}x Cross</code>\n"
                f"🛡️ <b>Risk Config:</b> <code>{risk_str}</code>\n"
                f"🕒 <b>Time:</b> <code>{fmt_ist_datetime_sec()}</code>\n"
                f"{TG_DIVIDER}\n"
                f"🔗 <a href=\"{j_url}\">Open Live Trading Journal</a>"
            )
            HUB.send_telegram(msg, kind="open")

        HUB.executor.submit(_fanout_and_notify_open)

    def _record_partial_scale_out(self, acct: MultiBrokerAccountClient, pos: Dict[str, Any], take_lots: float, fill_px: float, fee_rate: float, tag: str):
        symbol = pos["symbol"]
        spec = PAIR_SPECS[symbol]
        is_long = pos["direction"] == "LONG"
        s_mult = 1.0 if is_long else -1.0
        take_f = float(take_lots)
        cur_lots = float(pos["lots"])
        if take_f <= 0 or take_f >= cur_lots:
            return
        if not pos.get("already_filled_on_exchange"):
            if acct.broker_type == "DELTA":
                acct.place_market_order(symbol, pos["direction"], take_f, fill_px, reduce_only=True)
            else:
                acct.dispatch_broker_action("PARTIAL_CLOSE", symbol, pos["direction"], take_f, fill_px, pos["sl_dist"], 0.0, reason=tag)

        pv = spec["lot_size"] if acct.broker_type == "DELTA" else float(pos.get("point_value", 1.0))
        q_part = take_f * pv
        g_part = s_mult * (fill_px - float(pos["entry_price"])) * q_part
        ex_comm = float(pos.pop("exchange_fill_commission", 0.0) or 0.0)
        if ex_comm > 0 and acct.broker_type == "DELTA":
            in_leg = self._est_fee(acct, symbol, q_part, float(pos["entry_price"]), is_maker=bool(pos.get("entry_is_maker", False)), sides=1)
            f_part = round(in_leg + ex_comm, 4)
        else:
            f_part = self._est_roundtrip_fee(
                acct,
                symbol,
                q_part if acct.broker_type == "DELTA" else take_f,
                float(pos["entry_price"]),
                fill_px,
                entry_is_maker=bool(pos.get("entry_is_maker", False)),
                exit_is_maker=(fee_rate == spec["maker_fee"]),
            )

        pos["realized_gross_usd"] = round(pos.get("realized_gross_usd", 0.0) + g_part, 4)
        pos["realized_fee_usd"] = round(pos.get("realized_fee_usd", 0.0) + f_part, 4)
        pos["lots"] = fmt_qty_json(round(cur_lots - take_f, 4))
        pos["unit_qty"] = round(float(pos["lots"]) * pv, 5)
        if tag not in pos["partial_tags"]:
            pos["partial_tags"].append(tag)

        if acct.broker_type == "DELTA":
            acct.sync_exchange_sl(symbol, pos["direction"], pos["lots"], pos["cur_sl"], pos)
            # Ensure remaining resting Maker TP tranches never exceed remaining open position lots,
            # while keeping the final TP2 tranche intact at full remaining runner lots (never shrinking by 1 lot!)
            if acct.is_live_authenticated and pos.get("active_partials"):
                rem_cap = int(round(float(pos["lots"])))
                pid = PAIR_SPECS[symbol]["product_id"]
                new_tp_ids = []
                remaining_aps = [a for a in pos["active_partials"] if not a.get("done")]
                for idx_ap, ap in enumerate(remaining_aps):
                    is_last_ap = (idx_ap == len(remaining_aps) - 1) or bool(ap.get("is_final_tp"))
                    ap_lots = int(round(float(ap.get("lots", 0))))
                    old_oid = ap.get("order_id")
                    max_allowed = rem_cap if is_last_ap else max(0, rem_cap - 1)
                    if max_allowed <= 0:
                        if old_oid:
                            acct.request("DELETE", "/v2/orders", {"id": old_oid, "product_id": pid}, tag=f"TRIM_TP_{symbol}")
                        ap["order_id"] = None
                        ap["done"] = True
                    elif ap_lots > max_allowed:
                        if old_oid:
                            acct.request("DELETE", "/v2/orders", {"id": old_oid, "product_id": pid}, tag=f"TRIM_TP_{symbol}")
                        ap["lots"] = max_allowed
                        rem_cap -= max_allowed
                        new_oid = acct.place_maker_tp_order(symbol, pos["direction"], ap["lots"], float(ap["px"]))
                        ap["order_id"] = new_oid
                        if new_oid:
                            new_tp_ids.append(new_oid)
                    else:
                        rem_cap -= ap_lots
                        if old_oid:
                            new_tp_ids.append(old_oid)
                pos["tp_order_ids"] = new_tp_ids
        else:
            trail_offset = s_mult * (float(pos["cur_sl"]) - float(pos["entry_price"]))
            acct.dispatch_broker_action("MODIFY_SL", symbol, pos["direction"], float(pos["lots"]), fill_px, pos["sl_dist"], float(pos.get("tp_dist", 0.0)), trail_offset=trail_offset, reason=tag)

        HUB.queue_trail_or_partial_telegram(
            event_kind="PARTIAL",
            milestone_key=f"PARTIAL_{tag}_{int(pos.get('entry_ts', 0) // 60)}",
            title_label=str(tag),
            pos=pos,
            acct=acct,
            detail_str=f"{fmt_qty_json(take_lots)} Lots @ ${fill_px:,.2f} (Runner: {pos['lots']} Lots)",
        )

    def manage_position(self, account_id: str, symbol: str, h_px: float, l_px: float, c_px: float, is_bar_close: bool = False, ctx: Optional[Dict[str, Any]] = None):
        pos = HUB.open_positions.get((account_id, symbol))
        if not pos:
            return
        acct = next((a for a in HUB.accounts if a.id == account_id), None) or HUB.get_default_account()
        if not acct:
            return
        spec = PAIR_SPECS[symbol]

        now_ts = (
            (int(ctx["bar_ts"]) + 60)
            if (is_bar_close and ctx and ctx.get("bar_ts"))
            else (int(ctx["tick_ts"]) if (ctx and ctx.get("tick_ts")) else int(time.time()))
        )
        bar_check_ts = int(ctx["bar_ts"]) if (is_bar_close and ctx and ctx.get("bar_ts")) else now_ts
        c_ts_arg = now_ts if (ctx and (ctx.get("bar_ts") or ctx.get("tick_ts"))) else None
        pos["hold_mins"] = max(0, int((now_ts - pos["entry_ts"]) // 60))
        is_long = pos["direction"] == "LONG"
        s_mult = 1.0 if is_long else -1.0
        is_delta = (acct.broker_type == "DELTA")
        e_px = float(pos["entry_price"])
        chart_e_px = float(pos.get("chart_entry_price") or e_px) if is_delta else e_px
        sl_dist = float(pos["sl_dist"])
        exit_sd = float(pos["exit_sd"])
        cur_sl = float(pos["cur_sl"])

        pos["current_price"] = round(c_px, 2)
        live_pts = s_mult * (c_px - e_px)
        pos["r_multiple"] = round(live_pts / sl_dist, 2) if sl_dist > 0 else 0.0
        open_gross = live_pts * float(pos["unit_qty"])
        open_fee = self._est_roundtrip_fee(
            acct,
            symbol,
            float(pos["unit_qty"]) if is_delta else float(pos["lots"]),
            e_px,
            c_px,
            entry_is_maker=bool(pos.get("entry_is_maker", False)),
            exit_is_maker=False,
        )
        tot_gross = pos.get("realized_gross_usd", 0.0) + open_gross
        tot_fee = pos.get("realized_fee_usd", 0.0) + open_fee
        pos["fee_usd"] = round(tot_fee, 2)
        pos["unrealized_pnl_usd"] = round(tot_gross - tot_fee, 2)

        m_mkt = HUB.markets.get(symbol)
        cur_sp = float((ctx or {}).get("spread") or (m_mkt.l2_depth.get("spread") if m_mkt else 0.0) or spec["default_spread"])
        h_sp = 0.5 * cur_sp

        # ======================================================================
        # CYCLE-8 ALPHA HYBRID EXACT CLOSED-1M LIFECYCLE (`is_c8_lifecycle == True`)
        # Shared `chart_e_px`, `init_sl`, `tp1_price`, `tp2_price` & `cur_sl` across ALL Delta accounts!
        # ======================================================================
        if pos.get("is_c8_lifecycle"):
            has_live_resting_sl = bool(is_delta and acct.is_live_authenticated and pos.get("sl_order_id"))
            has_live_resting_tp = bool(is_delta and acct.is_live_authenticated and pos.get("tp_order_ids"))

            if not is_bar_close:
                # ANTI-OVERTRADING GUARD: Zero BE / Deep-Ratchet / ATR-Trail / Time-Exit mutations on 1s ticks!
                # Live Delta resting Stop & Limit TP1/TP2 orders execute natively at 0ms on the exchange.
                # Only simulate passive resting SL / TP1 / TP2 fills for Paper / non-live accounts (or emergency missing-SL failsafe).
                if not has_live_resting_sl:
                    if (l_px <= cur_sl) if is_long else (h_px >= cur_sl):
                        st_i = int(pos.get("stage", 0))
                        rsn_tick = "STOP_LOSS" if st_i == 0 else ("BREAKEVEN_LOCK" if st_i == 1 else "SWING_TRAIL_WIN")
                        self.close_position(acct, pos, cur_sl, rsn_tick, close_ts=c_ts_arg)
                        return
                else:
                    # Emergency failsafe only if price blew far past resting SL without exchange fill (>0.40R past SL)
                    em_tol = max(0.40 * sl_dist, float(spec["max_spread"]) * 3.0)
                    if ((cur_sl - c_px) >= em_tol) if is_long else ((c_px - cur_sl) >= em_tol):
                        st_i = int(pos.get("stage", 0))
                        rsn_em = "STOP_LOSS" if st_i == 0 else ("BREAKEVEN_LOCK" if st_i == 1 else "SWING_TRAIL_WIN")
                        self.close_position(acct, pos, round_symbol_tick(symbol, c_px), rsn_em, close_ts=c_ts_arg)
                        return

                if not (is_delta and acct.is_live_authenticated):
                    # Passive Paper TP1 / TP2 limit simulation on 1s ticks
                    for p in pos.get("active_partials", []):
                        if p.get("done") or float(pos["lots"]) <= 0:
                            continue
                        p_px = float(p["px"])
                        tp_hit_t = ((h_px - h_sp) >= p_px) if is_long else ((l_px + h_sp) <= p_px)
                        if tp_hit_t:
                            p["done"] = True
                            if p.get("is_final_tp") or float(p["lots"]) >= float(pos["lots"]):
                                self.close_position(acct, pos, p_px, "TP2_TARGET", is_maker=True, close_ts=c_ts_arg)
                                return
                            take_l = min(float(p["lots"]), float(pos["lots"]))
                            self._record_partial_scale_out(acct, pos, take_l, p_px, spec["maker_fee"], str(p.get("name") or "TP1"))
                            pos["tp1_filled"] = True
                            be_tp1 = round_symbol_tick(symbol, chart_e_px + s_mult * 0.30 * sl_dist)
                            if (be_tp1 > pos["cur_sl"]) if is_long else (be_tp1 < pos["cur_sl"]):
                                pos["cur_sl"] = be_tp1
                                pos["sl_price"] = be_tp1
                                pos["stage"] = max(int(pos.get("stage", 0)), 2)
                                pos["stage_reason"] = "SWING_TRAIL_WIN"
                                HUB.save_runtime_config()
                    tp1_p_chk = float(pos.get("tp1_price") or 0.0)
                    if tp1_p_chk > 0 and (not pos.get("tp1_filled")) and int(pos.get("stage", 0)) < 2:
                        if ((h_px - h_sp) >= tp1_p_chk) if is_long else ((l_px + h_sp) <= tp1_p_chk):
                            pos["tp1_filled"] = True
                            be_tp1 = round_symbol_tick(symbol, chart_e_px + s_mult * 0.30 * sl_dist)
                            if (be_tp1 > pos["cur_sl"]) if is_long else (be_tp1 < pos["cur_sl"]):
                                pos["cur_sl"] = be_tp1
                                pos["sl_price"] = be_tp1
                                pos["stage"] = max(int(pos.get("stage", 0)), 2)
                                pos["stage_reason"] = "SWING_TRAIL_WIN"
                                HUB.save_runtime_config()
                return

            # Closed 1-Minute Bar Cycle-8 Lifecycle (100% Parity with Cycle-8 V4/V3 Backtests)
            ex_kw = C8_EX_CONFIGS.get(str(pos.get("c8_ex_key") or ""), C8_EX_CONFIGS["ETH_CRYPTO_V4"])
            atr_v = max(float(pos.get("c8_tf_atr") or sl_dist), 1e-6)
            o_bar = float((ctx or {}).get("o", c_px))

            # 1. Passive Stop-Loss / Trailing-Stop Check on Closed 1m Candle
            if (l_px <= cur_sl) if is_long else (h_px >= cur_sl):
                if (not has_live_resting_sl) or ((c_px <= cur_sl) if is_long else (c_px >= cur_sl)):
                    st_i = int(pos.get("stage", 0))
                    rsn_sl = "STOP_LOSS" if st_i == 0 else ("BREAKEVEN_LOCK" if st_i == 1 else "SWING_TRAIL_WIN")
                    gap_sl_px = round_symbol_tick(symbol, min(o_bar, cur_sl) if is_long else max(o_bar, cur_sl))
                    self.close_position(acct, pos, gap_sl_px if not acct.is_live_authenticated else cur_sl, rsn_sl, close_ts=c_ts_arg)
                    return

            # 2. Gold Friday >= 20:50 UTC Weekend Flatten
            if symbol == "XAUTUSD":
                dt_u = datetime.fromtimestamp(bar_check_ts, tz=timezone.utc)
                if dt_u.weekday() == 4 and (dt_u.hour * 60 + dt_u.minute) >= (20 * 60 + 50):
                    self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "WEEKEND_CLOSE", close_ts=c_ts_arg)
                    return

            # 3. Update Causal 1m Favorable Excursion & Peak Price (Shared `chart_e_px` Anchor)
            fav = (h_px - chart_e_px) if is_long else (chart_e_px - l_px)
            if fav > float(pos.get("peak_fav", 0.0)):
                pos["peak_fav"] = fav
                pos["peak_bar"] = pos["hold_mins"]
            prev_peak = float(pos.get("peak_px") or chart_e_px)
            peak_px = max(prev_peak, h_px) if is_long else min(prev_peak, l_px)
            pos["peak_px"] = peak_px
            cur_mfe_r = fav / max(sl_dist, 1e-6)
            mfe_r_total = float(pos["peak_fav"]) / max(sl_dist, 1e-6)

            new_sl = cur_sl
            new_stage = int(pos.get("stage", 0))
            new_reason = str(pos.get("stage_reason") or "STOP_LOSS")

            # 4A. TP1 Partial Scale-Out (`tp1_r`) & +0.30R Floor Lock
            tp1_px = float(pos.get("tp1_price") or 0.0)
            if float(ex_kw.get("tp1_w", 0.0)) > 0 and tp1_px > 0 and (not pos.get("tp1_filled")) and new_stage < 2:
                if ((h_px - h_sp) >= tp1_px) if is_long else ((l_px + h_sp) <= tp1_px):
                    for p in pos.get("active_partials", []):
                        if p.get("done") or p.get("is_final_tp"):
                            continue
                        if is_delta and acct.is_live_authenticated and p.get("order_id"):
                            continue
                        p["done"] = True
                        take_l = min(float(p["lots"]), float(pos["lots"]))
                        if 0 < take_l < float(pos["lots"]):
                            self._record_partial_scale_out(acct, pos, take_l, tp1_px, spec["maker_fee"], str(p.get("name") or "TP1"))
                    # Lock +0.30R floor on Paper, 1-lot Live Delta (which has only 1-lot TP2 resting), or once TP1 order filled
                    has_unfilled_live_tp1 = bool(
                        is_delta
                        and acct.is_live_authenticated
                        and any((not p.get("done") and not p.get("is_final_tp") and p.get("order_id")) for p in pos.get("active_partials", []))
                    )
                    if not has_unfilled_live_tp1:
                        pos["tp1_filled"] = True
                        be_tp1 = round_symbol_tick(symbol, chart_e_px + s_mult * 0.30 * sl_dist)
                        if (be_tp1 > new_sl) if is_long else (be_tp1 < new_sl):
                            new_sl = be_tp1
                        new_stage = max(new_stage, 2)
                        new_reason = "SWING_TRAIL_WIN"

            # 4B. TP2 Runner Target (`tp2_r`)
            tp2_px = float(pos.get("tp2_price") or pos.get("tp_price") or 0.0)
            if tp2_px > 0 and (((h_px - h_sp) >= tp2_px) if is_long else ((l_px + h_sp) <= tp2_px)):
                if not has_live_resting_tp:
                    self.close_position(acct, pos, tp2_px, "TP2_TARGET", is_maker=True, close_ts=c_ts_arg)
                    return

            # 5. Stage 1 Breakeven Lock (`be_r` -> `be_lock`)
            if new_stage == 0 and cur_mfe_r >= float(ex_kw["be_r"]):
                be_p = round_symbol_tick(symbol, chart_e_px + s_mult * float(ex_kw["be_lock"]) * sl_dist)
                if (be_p > new_sl) if is_long else (be_p < new_sl):
                    new_sl = be_p
                new_stage = 1
                new_reason = "BREAKEVEN_LOCK"

            # 6. Deep Profit Ratchets (`deep1_r` -> `deep1_lock`, `deep2_r` -> `deep2_lock`)
            for dr_k, dl_k in (("deep1_r", "deep1_lock"), ("deep2_r", "deep2_lock")):
                if float(ex_kw.get(dr_k, 0.0)) > 0 and cur_mfe_r >= float(ex_kw[dr_k]):
                    dp = round_symbol_tick(symbol, chart_e_px + s_mult * float(ex_kw[dl_k]) * sl_dist)
                    if (dp > new_sl) if is_long else (dp < new_sl):
                        new_sl = dp
                    new_stage = max(new_stage, 2)
                    new_reason = "SWING_TRAIL_WIN"

            # 7. Dynamic ATR Chandelier Trail (`trail_start_r`, `trail_atr_m`, `deep_trail_atr_m`)
            if cur_mfe_r >= float(ex_kw["trail_start_r"]):
                new_stage = max(new_stage, 2)
                tm = float(ex_kw["trail_atr_m"])
                if float(ex_kw.get("deep_trail_atr_m", 0.0)) > 0 and float(ex_kw.get("deep1_r", 0.0)) > 0 and mfe_r_total >= float(ex_kw["deep1_r"]):
                    tm = min(tm, float(ex_kw["deep_trail_atr_m"]))
                tr_sl = round_symbol_tick(symbol, (peak_px - tm * atr_v) if is_long else (peak_px + tm * atr_v))
                if (tr_sl > new_sl) if is_long else (tr_sl < new_sl):
                    new_sl = tr_sl
                    new_stage = max(new_stage, 4)
                    new_reason = "SWING_TRAIL_WIN"

            pos["stage"] = new_stage
            pos["stage_reason"] = new_reason

            # 8. Sync Monotonic SL Tightening Identically Across All Delta Accounts
            sl_tightened = (new_sl > cur_sl) if is_long else (new_sl < cur_sl)
            if sl_tightened:
                if is_delta and acct.is_live_authenticated and ((is_long and new_sl >= c_px) or ((not is_long) and new_sl <= c_px)):
                    # Price already closed beyond the newly locked profit floor on this 1m bar; close at market immediately
                    self.close_position(acct, pos, round_symbol_tick(symbol, c_px), new_reason, close_ts=c_ts_arg)
                    return
                pos["cur_sl"] = new_sl
                pos["sl_price"] = new_sl
                if is_delta:
                    acct.sync_exchange_sl(symbol, pos["direction"], pos["lots"], new_sl, pos)
                else:
                    trail_offset = s_mult * (float(new_sl) - e_px)
                    acct.dispatch_broker_action(
                        "MODIFY_SL", symbol, pos["direction"], float(pos["lots"]), c_px,
                        sl_dist, float(pos.get("tp_dist", 0.0)), trail_offset=trail_offset,
                        reason=new_reason,
                    )
                HUB.save_runtime_config()
                locked_r = round(s_mult * (float(new_sl) - chart_e_px) / max(sl_dist, 1e-6), 2)
                entry_bucket = int(pos.get("entry_ts", 0) // 60)
                last_alert_r = float(pos.get("last_alerted_locked_r", -99.0))
                last_alert_ts = float(pos.get("last_trail_alert_ts", 0.0))
                milestone_id = ""
                milestone_title = ""
                if new_stage == 1 and not pos.get("alerted_be"):
                    pos["alerted_be"] = True
                    milestone_id = f"BE_{entry_bucket}"
                    milestone_title = f"BREAKEVEN LOCKED ({locked_r:+.2f}R)"
                elif new_stage >= 2:
                    step_half_r = int(math.floor(max(0.0, locked_r) * 2.0))
                    prev_step = int(pos.get("last_trail_alert_step", 0))
                    if step_half_r >= 1 and step_half_r > prev_step and ((time.time() - last_alert_ts) >= 20.0 or (locked_r - last_alert_r) >= 0.40):
                        pos["last_trail_alert_step"] = step_half_r
                        milestone_id = f"RATCHET_{entry_bucket}_{step_half_r}"
                        milestone_title = f"TRAILING SL ({locked_r:+.2f}R LOCKED)"
                if milestone_id:
                    pos["last_alerted_locked_r"] = locked_r
                    pos["last_trail_alert_ts"] = time.time()
                    HUB.queue_trail_or_partial_telegram(
                        event_kind="TRAIL",
                        milestone_key=milestone_id,
                        title_label=milestone_title,
                        pos=pos,
                        acct=acct,
                        detail_str=f"${float(new_sl):,.2f} ({locked_r:+.2f}R)",
                    )

            # 9. Cycle-8 Time Exit (`base_hold`, extended to `ext_hold` when `tp1_filled == True`)
            base_hold = int(pos.get("max_hold_mins") or ex_kw["max_hold_m"])
            ext_hold = int(pos.get("max_hold_ext_mins") or ex_kw.get("max_hold_ext_m", base_hold))
            hm = int(pos["hold_mins"])
            tp1_ok = bool(pos.get("tp1_filled"))
            if hm >= ext_hold or (hm >= base_hold and not (ext_hold > base_hold and ex_kw.get("ext_cond") == "tp1_filled" and tp1_ok)):
                self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "TIME_EXIT", close_ts=c_ts_arg)
                return
            return

        # ======================================================================
        # CO-EXECUTED V3_L2 LIFECYCLE (`is_c8_lifecycle == False`)
        # Strictly closed-1m bar trailing/scratches (zero 1s tick overtrading!)
        # ======================================================================
        if not is_bar_close:
            if not (is_delta and acct.is_live_authenticated and pos.get("sl_order_id")):
                if (l_px <= cur_sl) if is_long else (h_px >= cur_sl):
                    self.close_position(acct, pos, cur_sl, pos.get("stage_reason") or "STOP_LOSS", close_ts=c_ts_arg)
                    return
            if (symbol == "XAUTUSD" or pos.get("outer_tp_r", 0.0) > 0) and pos.get("tp_price"):
                if not (is_delta and acct.is_live_authenticated and pos.get("tp_order_ids")):
                    tp_px_t = float(pos["tp_price"])
                    if tp_px_t > 0 and ((is_long and h_px >= tp_px_t) or ((not is_long) and l_px <= tp_px_t)):
                        tp_tag_t = "TP2_RUNNER" if pos.get("outer_tp_r", 0.0) > 0 else "SR_CEILING_TP"
                        self.close_position(acct, pos, tp_px_t, tp_tag_t, is_maker=True, close_ts=c_ts_arg)
                        return
            return

        fav = (h_px - chart_e_px) if is_long else (chart_e_px - l_px)
        if fav > pos["peak_fav"]:
            pos["peak_fav"] = fav
            pos["peak_bar"] = pos["hold_mins"]

        mfe_r = pos["peak_fav"] / exit_sd if exit_sd > 0 else 0.0
        cur_close_r = s_mult * (c_px - chart_e_px) / exit_sd if exit_sd > 0 else 0.0
        sl_close_r = s_mult * (c_px - chart_e_px) / sl_dist if sl_dist > 0 else 0.0

        # 1. Active 1-Second Failsafe Stop-Loss / Trailing-Stop Cut
        stop_hit = (l_px <= cur_sl) if is_long else (h_px >= cur_sl)
        if stop_hit:
            self.close_position(acct, pos, cur_sl, pos.get("stage_reason") or "STOP_LOSS", close_ts=c_ts_arg)
            return

        # 2. Multi-TP Partial Limit Fills
        sl_changed = False
        for p in pos.get("active_partials", []):
            if p["done"] or float(pos["lots"]) <= 0:
                continue
            if is_delta and acct.is_live_authenticated and p.get("order_id"):
                continue
            tp_hit = (h_px >= p["px"]) if is_long else (l_px <= p["px"])
            if tp_hit:
                p["done"] = True
                take_l = min(float(p["lots"]), float(pos["lots"]))
                if take_l >= float(pos["lots"]):
                    self.close_position(acct, pos, p["px"], p["name"], is_maker=True, close_ts=c_ts_arg)
                    return
                self._record_partial_scale_out(acct, pos, take_l, p["px"], spec["maker_fee"], p["name"])
                if p.get("stop_r") is not None:
                    ns = round_symbol_tick(symbol, chart_e_px + s_mult * float(p["stop_r"]) * exit_sd) if is_delta else round(e_px + s_mult * float(p["stop_r"]) * exit_sd, 2)
                    if (ns > pos["cur_sl"] and ns < c_px) if is_long else (ns < pos["cur_sl"] and ns > c_px):
                        pos["cur_sl"] = ns
                        pos["sl_price"] = ns
                        pos["stage"] = max(pos["stage"], 2)
                        pos["stage_reason"] = f"{p['name']}_FLOOR"
                        sl_changed = True

        # 3. Gold Outer Chart S/R Ceiling TP + BTC 24H 5.0R Runner TP
        if (symbol == "XAUTUSD" or pos.get("outer_tp_r", 0.0) > 0) and pos.get("tp_price"):
            if not (is_delta and acct.is_live_authenticated and pos.get("tp_order_ids")):
                tp_px = float(pos["tp_price"])
                if tp_px > 0 and ((is_long and h_px >= tp_px) or ((not is_long) and l_px <= tp_px)):
                    tp_tag = "TP2_RUNNER" if pos.get("outer_tp_r", 0.0) > 0 else "SR_CEILING_TP"
                    self.close_position(acct, pos, tp_px, tp_tag, is_maker=True, close_ts=c_ts_arg)
                    return

        # 3B. Exact Friday 20:55 UTC CME Gold Weekend Flatten (backtest_gold_prop_accounts.py L454)
        if symbol == "XAUTUSD":
            dt_now_u = datetime.fromtimestamp(bar_check_ts, tz=timezone.utc)
            if dt_now_u.weekday() == 4 and (dt_now_u.hour * 60 + dt_now_u.minute) >= (20 * 60 + 50):
                self.close_position(acct, pos, round(c_px, 2), "FRIDAY_WEEKEND_PROFIT_LOCK", close_ts=c_ts_arg)
                return

        # 3C. Exact V1 (P3_FULL_20YR_NO_HALFCUT) Unified 3-Asset Lifecycle
        is_btc_24h_kz = (symbol == "BTCUSD" and ("24H_BTC" in str(pos.get("setup_agent", "")) or pos.get("sl_tier") == "24H_L2_SL_HUNT"))
        is_atlas = bool(pos.get("is_atlas", pos.get("setup_agent") == "17:ATLAS"))
        is_liq_box = bool(pos.get("is_liq_box", False))
        liq_target_px = pos.get("liq_target_px")
        box_mid_px = pos.get("box_mid_px")
        has_liq_magnet = liq_target_px is not None and float(liq_target_px or 0.0) > 0.0

        if has_liq_magnet:
            lt_px = float(liq_target_px)
            if int(pos.get("liq_touched_min", -1)) < 0 and ((h_px >= lt_px) if is_long else (l_px <= lt_px)):
                pos["liq_touched_min"] = int(pos["hold_mins"])

        sr_walls = pos.get("sr_walls") or []
        sr1h = float(pos.get("sr1h", 1.0))

        trail_ctx = ctx or HUB.markets[symbol].last_ctx
        htf_p = (trail_ctx.get("htf_pack") if trail_ctx else None) or {}
        owen_sc = float((trail_ctx or {}).get("owen_score", 0.0))
        safe_hav = bool((trail_ctx or {}).get("safe_haven_ov", False))

        if ctx:
            exit_bmss = ctx["b_mss"] if symbol == "XAUTUSD" else ctx["b_mss_5b"]
            exit_smss = ctx["s_mss"] if symbol == "XAUTUSD" else ctx["s_mss_5b"]
            exit_vz = ctx["vz"] if symbol == "XAUTUSD" else ctx["vol_z_30"]
        else:
            exit_bmss = False
            exit_smss = False
            exit_vz = 0.0

        opp_votes = int(htf_p.get("bear_votes", 0) if is_long else htf_p.get("bull_votes", 0))
        flow_with_us = bool(htf_p.get("bull_flow_ok", True) if is_long else htf_p.get("bear_flow_ok", True))
        macro_with_us = (owen_sc >= 0.35) if is_long else (owen_sc <= -0.35 and not (symbol == "XAUTUSD" and safe_hav))
        macro_flip_against = (owen_sc <= -0.85) if is_long else ((owen_sc >= 0.85) or (symbol == "XAUTUSD" and safe_hav))
        if macro_flip_against:
            opp_votes += 1

        next_res_v = float(htf_p.get("next_htf_res") or (c_px + 10.0 * exit_sd))
        next_sup_v = float(htf_p.get("next_htf_sup") or (c_px - 10.0 * exit_sd))
        htf_room_pts = (next_res_v - c_px) if is_long else (c_px - next_sup_v)
        htf_room_r = htf_room_pts / max(exit_sd, 1e-6)
        near_major_wall = (htf_room_pts <= 4.5) if symbol == "XAUTUSD" else (htf_room_pts <= 0.45 * exit_sd)

        liq_touched_m = int(pos.get("liq_touched_min", -1))
        mins_since_liq = (int(pos["hold_mins"]) - liq_touched_m) if liq_touched_m >= 0 else -1
        liq_pool_rejecting = False
        stop_cascade_active = False

        if is_bar_close and ctx:
            opp_mss = exit_smss if is_long else exit_bmss
            opp_d5 = (ctx["d5"] < 0) if is_long else (ctx["d5"] > 0)
            opp_d15 = (ctx["d15"] < 0) if is_long else (ctx["d15"] > 0)
            ema15_lost = (c_px < ctx["ema15"]) if is_long else (c_px > ctx["ema15"])
            sw20_brk = (c_px < ctx["sl20"]) if is_long else (c_px > ctx["sh20"])

            # 4A. Scratch & Flip when an opposing 17:ATLAS 30m launch fires at stage 0
            at_new = htf_p.get("atlas_30m_sig")
            min_flip_m = 30 if symbol == "XAUTUSD" else 45
            max_flip_r = 0.70 if symbol == "XAUTUSD" else 0.45
            if at_new and at_new.get("direction") != pos["direction"] and pos["stage"] == 0 and pos["hold_mins"] >= min_flip_m and cur_close_r <= max_flip_r:
                self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "SCRATCH_AND_FLIP", close_ts=c_ts_arg)
                return

            # 4B. 5-Rule Liquidity-Pool Progress, Retest-Proof BE, Spike-Bank & Toxic-Coil Scratch
            if has_liq_magnet:
                lt_px = float(liq_target_px)
                liq_dist_pts = max(abs(lt_px - chart_e_px), 4.0 if symbol == "XAUTUSD" else (50.0 if symbol == "BTCUSD" else 3.0))
                liq_prog = pos["peak_fav"] / liq_dist_pts
                if symbol == "XAUTUSD" and pos["stage"] < 2 and liq_prog >= 0.76:
                    be_liq = round_symbol_tick(symbol, chart_e_px + s_mult * 0.48 * exit_sd)
                    if (be_liq > pos["cur_sl"] and be_liq < c_px) if is_long else (be_liq < pos["cur_sl"] and be_liq > c_px):
                        pos["cur_sl"] = be_liq
                        pos["sl_price"] = be_liq
                        pos["stage"] = 2
                        pos["stage_reason"] = "LIQ_BOX_RETEST_PROOF_BE"
                        sl_changed = True

                if liq_touched_m >= 0:
                    tol_beyond = 0.15 if symbol == "XAUTUSD" else (15.0 if symbol == "BTCUSD" else 0.80)
                    tol_inside = 0.35 if symbol == "XAUTUSD" else (40.0 if symbol == "BTCUSD" else 1.80)
                    min_htf_casc = 2.8 if symbol == "XAUTUSD" else 1.6
                    beyond_pool = (c_px >= lt_px - tol_beyond) if is_long else (c_px <= lt_px + tol_beyond)
                    back_inside = (c_px < lt_px - tol_inside) if is_long else (c_px > lt_px + tol_inside)
                    if (beyond_pool or htf_room_r >= min_htf_casc) and (flow_with_us or macro_with_us) and opp_votes <= 1:
                        stop_cascade_active = True
                    elif mins_since_liq <= 4 and back_inside:
                        wick_rej = (c_px < ctx["o"] and (ctx["uw"] >= 1.00 or opp_d5)) if is_long else (c_px > ctx["o"] and (ctx["lw"] >= 1.00 or opp_d5))
                        if symbol == "XAUTUSD":
                            liq_pool_rejecting = wick_rej or (opp_votes >= 2)
                        else:
                            liq_pool_rejecting = wick_rej and (opp_votes >= 3)

                    if (s_mult * (c_px - lt_px)) >= 0.85 * exit_sd:
                        ret_buf = 0.42 if symbol == "XAUTUSD" else 0.40
                        sr_ret_sl = round_symbol_tick(symbol, lt_px - s_mult * (ret_buf * exit_sd))
                        if (sr_ret_sl > pos["cur_sl"] and sr_ret_sl < c_px) if is_long else (sr_ret_sl < pos["cur_sl"] and sr_ret_sl > c_px):
                            pos["cur_sl"] = sr_ret_sl
                            pos["sl_price"] = sr_ret_sl
                            pos["stage"] = 4
                            pos["stage_reason"] = "LIQ_BREAK_RETEST_FLOOR"
                            sl_changed = True
                else:
                    tox_wait = 45 if symbol == "XAUTUSD" else 90
                    if is_liq_box and pos["hold_mins"] >= tox_wait and (-0.42 <= cur_close_r <= 0.12) and box_mid_px is not None:
                        below_mid = (c_px < float(box_mid_px)) if is_long else (c_px > float(box_mid_px))
                        tox_trig = (opp_votes >= 3 or macro_flip_against) if symbol == "XAUTUSD" else (opp_votes >= 3 and macro_flip_against)
                        if below_mid and (not flow_with_us) and tox_trig:
                            self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "TOXIC_COIL_SCRATCH", close_ts=c_ts_arg)
                            return

                if liq_pool_rejecting:
                    bank_ok = (opp_votes >= 2 or macro_flip_against) if symbol == "XAUTUSD" else (opp_votes >= 3 and macro_flip_against)
                    if bank_ok:
                        self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "LIQ_POOL_SPIKE_BANK_TP", close_ts=c_ts_arg)
                        return

            # 4C. S/R Wall Rejection & S/R-Flip Floor
            wall_rejecting = liq_pool_rejecting
            broke_past_pool = has_liq_magnet and (liq_touched_m >= 0) and (
                pos["peak_fav"] >= (abs(float(liq_target_px) - chart_e_px) + 0.25 * exit_sd)
            )
            in_retest_grace = broke_past_pool and (0 <= mins_since_liq <= 15) and (not liq_pool_rejecting) and (not macro_flip_against)

            if symbol == "XAUTUSD" and (not has_liq_magnet or liq_touched_m >= 0) and mfe_r >= 1.25:
                for w in sr_walls:
                    if (0.95 * w <= mfe_r <= 1.08 * w) and cur_close_r >= 1.10:
                        rej = (
                            (c_px < ctx["o"] and (ctx["d5"] < 0 or ctx["uw"] >= 1.05 or c_px < ctx["ema9"]))
                            or ((pos["hold_mins"] - pos["peak_bar"] >= 2) and cur_close_r >= 0.88 * w and (ctx["d5"] < 0 or exit_smss))
                        ) if is_long else (
                            (c_px > ctx["o"] and (ctx["d5"] > 0 or ctx["lw"] >= 1.05 or c_px > ctx["ema9"]))
                            or ((pos["hold_mins"] - pos["peak_bar"] >= 2) and cur_close_r >= 0.88 * w and (ctx["d5"] > 0 or exit_bmss))
                        )
                        if rej:
                            wall_rejecting = True
                            break
                    elif mfe_r > 1.08 * w and not (has_liq_magnet and 0 <= mins_since_liq <= 12):
                        fl_sl = round_symbol_tick(symbol, chart_e_px + s_mult * (w * 0.86) * exit_sd)
                        if (fl_sl > pos["cur_sl"] and fl_sl < c_px) if is_long else (fl_sl < pos["cur_sl"] and fl_sl > c_px):
                            pos["cur_sl"] = fl_sl
                            pos["sl_price"] = fl_sl
                            pos["stage"] = 4
                            pos["stage_reason"] = "SR_FLIP_FLOOR"
                            sl_changed = True
                if wall_rejecting and (htf_room_r < 2.4 or opp_votes >= 3 or macro_flip_against):
                    w_tag = "SR_WALL_MACRO_TP" if macro_flip_against else "SR_WALL_AGENT_TP"
                    self.close_position(acct, pos, round_symbol_tick(symbol, c_px), w_tag, close_ts=c_ts_arg)
                    return
            elif symbol == "ETHUSD" and mfe_r >= 1.25 and (not in_retest_grace):
                for w in sr_walls:
                    if mfe_r > 1.08 * w and not ((htf_room_r >= 2.6 or stop_cascade_active) and macro_with_us):
                        fl_sl = round_symbol_tick(symbol, chart_e_px + s_mult * (w * 0.82) * exit_sd)
                        if (fl_sl > pos["cur_sl"] and fl_sl < c_px) if is_long else (fl_sl < pos["cur_sl"] and fl_sl > c_px):
                            pos["cur_sl"] = fl_sl
                            pos["sl_price"] = fl_sl
                            pos["stage"] = 4
                            pos["stage_reason"] = "SR_FLIP_FLOOR"
                            sl_changed = True

            # 5. Stage 0 Early Loss-Savers & Multi-Agent Macro Reversal Protection
            if symbol == "XAUTUSD":
                if not is_atlas:
                    if pos["stage"] == 0 and pos["hold_mins"] >= 6 and (pos["peak_fav"] / sl_dist) <= 0.32 and (-0.86 <= sl_close_r <= -0.68):
                        if opp_mss and sw20_brk and opp_d5 and exit_vz >= 1.15:
                            self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "INSTANT_PRE_SL_CUT", close_ts=c_ts_arg)
                            return
                    if (not is_liq_box) and pos["stage"] == 0 and sr1h <= 0.15 and pos["hold_mins"] >= 5 and mfe_r >= 0.50 and cur_close_r <= -0.25 and opp_mss and ema15_lost:
                        self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "FAILED_SR_BREAK_CUT", close_ts=c_ts_arg)
                        return
                    if pos["tf"] in ("1m", "5m") and pos["stage"] <= 1 and mfe_r >= (0.88 if has_liq_magnet else 0.75) and (0.18 <= cur_close_r <= 0.26) and opp_mss and opp_d5:
                        self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "FAST_REVERSAL_SAVE", close_ts=c_ts_arg)
                        return
                if cur_close_r >= 1.20 and near_major_wall and (opp_votes >= 3 or macro_flip_against):
                    self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "HTF_SR_OWEN_MACRO_TP", close_ts=c_ts_arg)
                    return
                if pos["hold_mins"] >= 10 and mfe_r >= 1.20 and cur_close_r >= 0.48 and ((mfe_r - cur_close_r) >= 0.50):
                    in_g_grace = has_liq_magnet and (0 <= mins_since_liq <= 15) and (not macro_flip_against)
                    if (not in_g_grace) and opp_mss and opp_d5 and opp_d15 and (htf_room_r < 3.2 or exit_vz >= 1.25 or macro_flip_against):
                        self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "AGENT_MACRO_PROFIT_LOCK", close_ts=c_ts_arg)
                        return
            elif symbol == "BTCUSD":
                if cur_close_r >= 1.55 and near_major_wall and (opp_votes >= 3 and macro_flip_against):
                    self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "HTF_SR_OWEN_MACRO_TP", close_ts=c_ts_arg)
                    return
            else:
                if pos.get("eth_pre_sl_cut") and pos["stage"] == 0 and pos["hold_mins"] >= 5 and mfe_r <= 0.32 and (-0.88 <= cur_close_r <= -0.60):
                    if opp_mss and sw20_brk and opp_d5 and exit_vz >= 0.90:
                        self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "PRE_SL_REV_CUT", close_ts=c_ts_arg)
                        return
                if pos["tf"] in ("1m", "5m") and pos["stage"] <= 1 and mfe_r >= (0.88 if has_liq_magnet else 0.75) and (0.18 <= cur_close_r <= 0.26) and opp_mss and opp_d5:
                    self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "FAST_REVERSAL_SAVE", close_ts=c_ts_arg)
                    return
                if cur_close_r >= 1.55 and near_major_wall and (opp_votes >= 3 and macro_flip_against):
                    self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "HTF_SR_OWEN_MACRO_TP", close_ts=c_ts_arg)
                    return

            # 6. Stage 1 Zone-Aware Smart Stall Lock & Gold Breathing Lock (is_atlas exempt on Gold; 10m on Crypto)
            if (not is_btc_24h_kz) and pos["stage"] <= 1 and not (symbol == "XAUTUSD" and is_atlas):
                if symbol == "XAUTUSD":
                    st_trig = 0.72 if has_liq_magnet else 0.54
                    st_bars = 12 if has_liq_magnet else 6
                    st_lock_r = 0.33
                    flow_flip = opp_mss and opp_d5 and (not has_liq_magnet or mfe_r >= 0.85)
                else:
                    st_trig = 0.76 if has_liq_magnet else 0.65
                    st_bars = 13 if has_liq_magnet else (10 if is_atlas else 8)
                    st_lock_r = 0.35
                    flow_flip = opp_mss and opp_d5 and (not has_liq_magnet or mfe_r >= 0.90)
                if mfe_r >= st_trig:
                    stalled = (pos["hold_mins"] - pos["peak_bar"]) >= st_bars
                    if flow_flip or (stalled and ema15_lost):
                        lock_dist = max(st_lock_r * exit_sd, max(0.35, pos.get("fee_be_pts", 0.0)) if symbol == "XAUTUSD" else pos.get("fee_be_pts", 0.0))
                        lock_px = round_symbol_tick(symbol, chart_e_px + s_mult * lock_dist)
                        if (c_px >= lock_px and lock_px > pos["cur_sl"]) if is_long else (c_px <= lock_px and lock_px < pos["cur_sl"]):
                            pos["cur_sl"] = lock_px
                            pos["sl_price"] = lock_px
                            pos["stage"] = max(pos["stage"], 1)
                            pos["stall_locked"] = True
                            pos["stage_reason"] = "SMART_STALL_LOCK"
                            sl_changed = True
                    elif symbol == "XAUTUSD" and (not has_liq_magnet) and stalled and (not ema15_lost) and (not pos.get("stall_locked")):
                        breath_r = min(0.40, max(0.12, mfe_r - 0.52))
                        lock_dist = max(breath_r * exit_sd, max(0.35, pos.get("fee_be_pts", 0.0)))
                        lock_px = round_symbol_tick(symbol, chart_e_px + s_mult * lock_dist)
                        if (c_px >= lock_px and lock_px > pos["cur_sl"]) if is_long else (c_px <= lock_px and lock_px < pos["cur_sl"]):
                            pos["cur_sl"] = lock_px
                            pos["sl_price"] = lock_px
                            pos["stage"] = max(pos["stage"], 1)
                            pos["stage_reason"] = "BREATHING_LOCK"
                            sl_changed = True

        # 7. Stage 2 Breakeven Lock (1.05R -> +0.45R Gold P3; 0.85R -> +0.35R 24H BTC KZ; 1.10R BTC; 1.15R ETH)
        if pos.get("fast_24h_be") or is_btc_24h_kz:
            be_trig, be_lock = 0.85, 0.35
        else:
            be_trig = 1.05 if symbol == "XAUTUSD" else (1.10 if symbol == "BTCUSD" else 1.15)
            be_lock = 0.45 if symbol == "XAUTUSD" else (0.40 if symbol == "BTCUSD" else 0.42)
        if pos["stage"] < 2 and mfe_r >= be_trig:
            be_dist = max(be_lock * exit_sd, max(0.35, pos.get("fee_be_pts", 0.0))) if symbol == "XAUTUSD" else (be_lock * exit_sd)
            be_px = round_symbol_tick(symbol, chart_e_px + s_mult * be_dist)
            if (be_px > pos["cur_sl"] and be_px < c_px) if is_long else (be_px < pos["cur_sl"] and be_px > c_px):
                pos["cur_sl"] = be_px
                pos["sl_price"] = be_px
                if not pos.get("stage_reason") or pos.get("stage_reason") in ("STOP_LOSS", "SMART_STALL_LOCK"):
                    pos["stage_reason"] = "BREAKEVEN_LOCK"
                sl_changed = True
            pos["stage"] = 2
            pos["stall_locked"] = False

        # 7B. Exact V1 P3 Progressive Stall Step-Up (BTC) & Dead-Gap Bridge (ETH)
        if is_bar_close and ctx:
            opp_d5_b = (ctx["d5"] < 0) if is_long else (ctx["d5"] > 0)
            opp_d15_b = (ctx["d15"] < 0) if is_long else (ctx["d15"] > 0)
            ema15_lost_b = (c_px < ctx["ema15"]) if is_long else (c_px > ctx["ema15"])
            if symbol == "BTCUSD" and pos["stage"] in (1, 2) and (0.85 <= mfe_r < 1.40) and (pos["hold_mins"] - pos["peak_bar"]) >= 14:
                if ema15_lost_b and opp_d5_b and opp_d15_b and opp_votes >= 3:
                    prog_sl = round_symbol_tick("BTCUSD", chart_e_px + s_mult * max(0.42 * exit_sd, 0.50 * mfe_r * exit_sd))
                    if (prog_sl > pos["cur_sl"] and prog_sl < c_px) if is_long else (prog_sl < pos["cur_sl"] and prog_sl > c_px):
                        pos["cur_sl"] = prog_sl
                        pos["sl_price"] = prog_sl
                        pos["stage_reason"] = "PROGRESSIVE_STALL_LOCK"
                        sl_changed = True
            elif symbol == "ETHUSD" and pos["stage"] in (1, 2) and (1.15 <= mfe_r < 1.35) and (pos["hold_mins"] - pos["peak_bar"]) >= 10:
                if ema15_lost_b and opp_d5_b and opp_d15_b:
                    gap_sl = round_symbol_tick("ETHUSD", chart_e_px + s_mult * (0.50 * mfe_r * exit_sd))
                    if (gap_sl > pos["cur_sl"] and gap_sl < c_px) if is_long else (gap_sl < pos["cur_sl"] and gap_sl > c_px):
                        pos["cur_sl"] = gap_sl
                        pos["sl_price"] = gap_sl
                        pos["stage_reason"] = "GAP_BRIDGE_LOCK"
                        sl_changed = True

        # 8. Exact V1 P3 FULL_HOLD_ADAPTIVE_TRAIL (100% shared chart_e_px across Paper & Live Delta)
        r_trig = 1.15 if symbol == "XAUTUSD" else ((1.50 if is_btc_24h_kz else 1.40) if symbol == "BTCUSD" else 1.35)
        if mfe_r >= r_trig:
            broke_pool_t = has_liq_magnet and (liq_touched_m >= 0) and (
                pos["peak_fav"] >= (abs(float(liq_target_px) - chart_e_px) + 0.25 * exit_sd)
            )
            in_ret_grace_t = (
                (has_liq_magnet and (0 <= mins_since_liq <= 15) and (not liq_pool_rejecting) and (not macro_flip_against))
                if symbol == "XAUTUSD"
                else (broke_pool_t and (0 <= mins_since_liq <= 15) and (not liq_pool_rejecting) and (not macro_flip_against))
            )
            in_sr = bool(trail_ctx and ((trail_ctx["rpos60"] >= 0.88) if is_long else (trail_ctx["rpos60"] <= 0.12))) or any(0.92 * w <= mfe_r <= 1.05 * w for w in sr_walls)

            if symbol == "XAUTUSD":
                if is_atlas:
                    keep_pct = 0.68 if (near_major_wall or macro_flip_against or mfe_r >= 5.5) else 0.46
                    cand_sl = chart_e_px + s_mult * max(0.42, mfe_r * keep_pct) * exit_sd
                    if is_bar_close and htf_p.get("is_m30_close") and float(htf_p.get("sw3_l30_prev", 0.0)) > 0:
                        sw30_px = (float(htf_p["sw3_l30_prev"]) - 0.80) if is_long else (float(htf_p["sw3_h30_prev"]) + 0.80)
                        cand_sl = max(cand_sl, sw30_px) if is_long else min(cand_sl, sw30_px)
                elif in_ret_grace_t:
                    cand_sl = chart_e_px + s_mult * max(0.48, mfe_r * 0.46) * exit_sd
                else:
                    if (htf_room_r >= 3.2 or stop_cascade_active) and (flow_with_us or macro_with_us) and opp_votes <= 1 and not macro_flip_against:
                        keep_pct = 0.54 if macro_with_us else 0.56
                    elif near_major_wall or opp_votes >= 2 or macro_flip_against:
                        keep_pct = 0.74
                    else:
                        keep_pct = 0.63
                    cand_sl = chart_e_px + s_mult * max(0.45, mfe_r * keep_pct) * exit_sd
                    if trail_ctx and mfe_r >= 1.65 and not ((htf_room_r >= 3.2 or stop_cascade_active) and (flow_with_us or macro_with_us)):
                        sw_px = (trail_ctx["swing_12_low"] - 0.20 * exit_sd) if is_long else (trail_ctx["swing_12_high"] + 0.20 * exit_sd)
                        cand_sl = max(cand_sl, sw_px) if is_long else min(cand_sl, sw_px)
            elif symbol == "BTCUSD":
                if in_ret_grace_t:
                    keep_pct = 0.50
                elif is_btc_24h_kz:
                    keep_pct = 0.54 if ((macro_with_us or stop_cascade_active) and htf_room_r >= 2.2) else 0.58
                elif (htf_room_r >= 2.4 or stop_cascade_active) and (flow_with_us or macro_with_us) and opp_votes <= 1 and not macro_flip_against:
                    keep_pct = 0.49 if (macro_with_us or stop_cascade_active) else 0.52
                elif near_major_wall or macro_flip_against or in_sr:
                    keep_pct = 0.65
                else:
                    keep_pct = 0.55
                cand_sl = chart_e_px + s_mult * max(0.40, mfe_r * keep_pct) * exit_sd
                if (
                    trail_ctx and mfe_r >= 1.60 and (not is_atlas) and (not is_btc_24h_kz) and (not in_ret_grace_t)
                    and not ((htf_room_r >= 2.4 or stop_cascade_active) and (macro_with_us or flow_with_us) and mfe_r < 3.4)
                ):
                    sw_px = (trail_ctx["swing_20_low"] - 0.18 * exit_sd) if is_long else (trail_ctx["swing_20_high"] + 0.18 * exit_sd)
                    cand_sl = max(cand_sl, sw_px) if is_long else min(cand_sl, sw_px)
            else:
                if in_ret_grace_t:
                    keep_pct = 0.49
                elif (htf_room_r >= 2.4 or stop_cascade_active) and (flow_with_us or macro_with_us) and opp_votes <= 1 and not macro_flip_against:
                    keep_pct = 0.49 if (macro_with_us or stop_cascade_active) else 0.51
                elif near_major_wall or macro_flip_against or in_sr:
                    keep_pct = 0.62
                else:
                    keep_pct = 0.52
                cand_sl = chart_e_px + s_mult * max(0.40, mfe_r * keep_pct) * exit_sd
                if (
                    trail_ctx and mfe_r >= 1.60 and (not is_atlas) and (not in_ret_grace_t)
                    and not ((htf_room_r >= 2.6 or stop_cascade_active) and (macro_with_us or flow_with_us) and mfe_r < 3.4)
                ):
                    sw_px = (trail_ctx["swing_20_low"] - 0.18 * exit_sd) if is_long else (trail_ctx["swing_20_high"] + 0.18 * exit_sd)
                    cand_sl = max(cand_sl, sw_px) if is_long else min(cand_sl, sw_px)

            cand_sl = round_symbol_tick(symbol, cand_sl)
            if (cand_sl > pos["cur_sl"] and cand_sl < c_px) if is_long else (cand_sl < pos["cur_sl"] and cand_sl > c_px):
                pos["cur_sl"] = cand_sl
                pos["sl_price"] = cand_sl
                pos["stage"] = 4
                pos["stall_locked"] = False
                pos["stage_reason"] = "FULL_HOLD_ADAPTIVE_TRAIL"
                sl_changed = True

        # 9. Exact V1 P3 Smart Time Engine (NEVER time-stop winners in profit trend!)
        if is_bar_close and ctx:
            htf_backing = bool(htf_p.get("active_d_hammer_bull") or htf_p.get("near_htf_sup")) if is_long else bool(htf_p.get("active_d_star_bear") or htf_p.get("near_htf_res"))
            sw60_lv = float(htf_p.get("sw60_l") or c_px)
            sw60_hv = float(htf_p.get("sw60_h") or c_px)
            if symbol == "XAUTUSD":
                in_prof = (cur_close_r >= 0.45) or (mfe_r >= 0.95) or (pos["stage"] >= 2)
                sw_wait = 150 if is_liq_box else 105
                st_wait = 250 if is_liq_box else 210
                if (not in_prof) and pos["hold_mins"] >= sw_wait and (-0.30 <= cur_close_r <= 0.25) and (mfe_r < 0.70):
                    if (not flow_with_us) and (not htf_backing) and (opp_votes >= 2 or macro_flip_against):
                        self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "SCRATCH_DEAD_SIDEWAYS", close_ts=c_ts_arg)
                        return
                    elif (not pos.get("box_hugged")) and (not is_liq_box):
                        hug_sl = round_symbol_tick(symbol, (sw60_lv - 0.70) if is_long else (sw60_hv + 0.70))
                        if (hug_sl > pos["cur_sl"] and hug_sl < c_px) if is_long else (hug_sl < pos["cur_sl"] and hug_sl > c_px):
                            pos["cur_sl"] = hug_sl
                            pos["sl_price"] = hug_sl
                            pos["box_hugged"] = True
                            pos["stage_reason"] = "SIDEWAYS_BOX_HUG_SL"
                            sl_changed = True
                if (not in_prof) and pos["hold_mins"] >= st_wait and cur_close_r <= 0.15:
                    self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "STALE_NON_PROFIT_EXIT", close_ts=c_ts_arg)
                    return
            else:
                in_prof = (cur_close_r >= 0.25) or (mfe_r >= 0.85) or (pos["stage"] >= 1)
                sw_wait = 300
                st_wait = 480
                hug_buf = 35.0 if symbol == "BTCUSD" else 1.50
                if (not in_prof) and pos["hold_mins"] >= sw_wait and (-0.28 <= cur_close_r <= 0.15) and (mfe_r < 0.65):
                    if (not flow_with_us) and (not htf_backing) and (opp_votes >= 3 and macro_flip_against):
                        self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "SCRATCH_DEAD_SIDEWAYS", close_ts=c_ts_arg)
                        return
                    elif (not pos.get("box_hugged")) and (not htf_backing) and (not macro_with_us) and (not has_liq_magnet):
                        hug_sl = round_symbol_tick(symbol, (sw60_lv - hug_buf) if is_long else (sw60_hv + hug_buf))
                        if (hug_sl > pos["cur_sl"] and hug_sl < c_px) if is_long else (hug_sl < pos["cur_sl"] and hug_sl > c_px):
                            pos["cur_sl"] = hug_sl
                            pos["sl_price"] = hug_sl
                            pos["box_hugged"] = True
                            pos["stage_reason"] = "SIDEWAYS_BOX_HUG_SL"
                            sl_changed = True
                if (not in_prof) and pos["hold_mins"] >= st_wait and cur_close_r <= 0.10:
                    self.close_position(acct, pos, round_symbol_tick(symbol, c_px), "STALE_NON_PROFIT_EXIT", close_ts=c_ts_arg)
                    return

        if sl_changed:
            if is_delta:
                acct.sync_exchange_sl(symbol, pos["direction"], pos["lots"], pos["cur_sl"], pos)
            else:
                trail_offset = s_mult * (float(pos["cur_sl"]) - e_px)
                acct.dispatch_broker_action(
                    "MODIFY_SL", symbol, pos["direction"], float(pos["lots"]), c_px,
                    sl_dist, float(pos.get("tp_dist", 0.0)), trail_offset=trail_offset,
                    reason=pos.get("stage_reason") or "TRAIL_SL",
                )
            HUB.save_runtime_config()
            locked_r = round(s_mult * (float(pos["cur_sl"]) - chart_e_px) / max(sl_dist, 1e-6), 2)
            st_reason = str(pos.get("stage_reason") or "TRAIL_SL")
            entry_bucket = int(pos.get("entry_ts", 0) // 60)
            last_alert_r = float(pos.get("last_alerted_locked_r", -99.0))
            last_alert_ts = float(pos.get("last_trail_alert_ts", 0.0))
            milestone_id = ""
            milestone_title = ""
            if st_reason in ("SMART_STALL_LOCK", "BREATHING_LOCK") and not pos.get("alerted_stall"):
                pos["alerted_stall"] = True
                milestone_id = f"STALL_{entry_bucket}"
                milestone_title = f"TRAILING SL ({st_reason} · {locked_r:+.2f}R)"
            elif st_reason in ("BREAKEVEN", "BREAKEVEN_LOCK", "LIQ_BOX_RETEST_PROOF_BE", "TP1_FLOOR", "TP2_FLOOR") and not pos.get("alerted_be"):
                pos["alerted_be"] = True
                milestone_id = f"BE_{entry_bucket}"
                milestone_title = f"BREAKEVEN LOCKED ({locked_r:+.2f}R)"
            elif pos.get("stage", 0) >= 4:
                step_half_r = int(math.floor(max(0.0, locked_r) * 2.0))
                prev_step = int(pos.get("last_trail_alert_step", 0))
                if step_half_r >= 1 and step_half_r > prev_step and ((time.time() - last_alert_ts) >= 20.0 or (locked_r - last_alert_r) >= 0.40):
                    pos["last_trail_alert_step"] = step_half_r
                    milestone_id = f"RATCHET_{entry_bucket}_{step_half_r}"
                    milestone_title = f"TRAILING SL ({locked_r:+.2f}R LOCKED)"
            if milestone_id:
                pos["last_alerted_locked_r"] = locked_r
                pos["last_trail_alert_ts"] = time.time()
                HUB.queue_trail_or_partial_telegram(
                    event_kind="TRAIL",
                    milestone_key=milestone_id,
                    title_label=milestone_title,
                    pos=pos,
                    acct=acct,
                    detail_str=f"${float(pos['cur_sl']):,.2f} ({locked_r:+.2f}R)",
                )

    def close_position(self, acct: MultiBrokerAccountClient, pos: Dict[str, Any], exit_px: float, reason: str, is_maker: bool = False, already_flat_on_exchange: bool = False, close_ts: Optional[int] = None):
        symbol = pos["symbol"]
        key = (acct.id, symbol)
        now_ts = int(close_ts) if close_ts is not None else int(time.time())
        if (not already_flat_on_exchange) and close_ts is None and (now_ts - pos.get("last_close_attempt_ts", 0) < 4):
            return
        pos["last_close_attempt_ts"] = now_ts

        if acct.broker_type == "DELTA":
            acct.cancel_known_bracket_orders(symbol, pos)
            if not already_flat_on_exchange and float(pos["lots"]) > 0:
                res = acct.place_market_order(symbol, pos["direction"], pos["lots"], exit_px, reduce_only=True)
                if acct.is_live_authenticated and not res.get("success"):
                    print(f"[CLOSE DEFERRED {symbol}] {acct.label}: {res.get('error')}")
                    return
                fill_raw = (res.get("result") or {}).get("average_fill_price") if isinstance(res.get("result"), dict) else None
                if fill_raw:
                    try:
                        exit_px = round(float(fill_raw), 2)
                    except Exception:
                        pass
                HUB.record_dispatch_log(
                    acct, "CLOSE", pos.get("broker_symbol", symbol), float(pos["lots"]),
                    True, 200 if acct.is_live_authenticated else 0, f"Closed @ ${exit_px:.2f} ({reason})"
                )
            if acct.is_live_authenticated:
                HUB.executor.submit(acct.sweep_residual_orders, symbol)
        else:
            if not already_flat_on_exchange and float(pos["lots"]) > 0:
                acct.dispatch_broker_action(
                    "CLOSE", symbol, pos["direction"], float(pos["lots"]), exit_px,
                    float(pos["sl_dist"]), 0.0, reason=reason,
                )

        spec = PAIR_SPECS[symbol]
        is_long = pos["direction"] == "LONG"
        s_mult = 1.0 if is_long else -1.0
        e_px = float(pos["entry_price"])
        if acct.broker_type == "MT5_API" and already_flat_on_exchange and pos.get("broker_fill_price"):
            e_px = float(pos["broker_fill_price"])
        pv = spec["lot_size"] if acct.broker_type == "DELTA" else float(pos.get("point_value", 1.0))
        rem_q = float(pos["lots"]) * pv

        mt5_rep_gross = pos.pop("mt5_reported_gross_usd", None)
        mt5_rep_fee = pos.pop("mt5_reported_fee_usd", None)
        if mt5_rep_gross is not None and acct.broker_type == "MT5_API":
            rem_gross = float(mt5_rep_gross)
        else:
            rem_gross = s_mult * (exit_px - e_px) * rem_q
        ex_comm = float(pos.pop("exchange_fill_commission", 0.0) or 0.0)
        if mt5_rep_fee is not None and acct.broker_type == "MT5_API":
            rem_fee = max(0.0, float(mt5_rep_fee))
        elif ex_comm > 0 and acct.broker_type == "DELTA":
            in_leg = self._est_fee(acct, symbol, rem_q, e_px, is_maker=bool(pos.get("entry_is_maker", False)), sides=1)
            rem_fee = round(in_leg + ex_comm, 4)
        else:
            rem_fee = self._est_roundtrip_fee(
                acct,
                symbol,
                rem_q if acct.broker_type == "DELTA" else float(pos["lots"]),
                e_px,
                exit_px,
                entry_is_maker=bool(pos.get("entry_is_maker", False)),
                exit_is_maker=is_maker,
            )

        gross_usd = round(pos.get("realized_gross_usd", 0.0) + rem_gross, 2)
        fee_usd = round(pos.get("realized_fee_usd", 0.0) + rem_fee, 2)
        net_usd = round(gross_usd - fee_usd, 2)

        pts = s_mult * (exit_px - e_px)
        r_mult = round(pts / float(pos["sl_dist"]), 2) if float(pos["sl_dist"]) > 0 else 0.0
        tags = list(pos.get("partial_tags", []))
        if reason not in tags:
            tags.append(reason)
        full_reason = "+".join(tags)

        closed_row = {
            "account_id": acct.id,
            "account_label": acct.label,
            "broker_type": acct.broker_type,
            "broker_symbol": pos.get("broker_symbol", symbol),
            "symbol": symbol,
            "direction": pos["direction"],
            "tf": pos["tf"],
            "setup_agent": pos["setup_agent"],
            "initiator": pos.get("initiator", pos["setup_agent"]),
            "orig_agent": pos.get("orig_agent", pos["setup_agent"]),
            "playbook": pos.get("playbook", ""),
            "entry_price": round(e_px, 2),
            "exit_price": round(float(exit_px), 2),
            "sl_price": round(float(pos["init_sl"]), 2),
            "lots": pos.get("initial_lots", pos["lots"]),
            "leverage": int(pos.get("leverage", acct.leverage)),
            "gross_pnl_usd": gross_usd,
            "fee_usd": fee_usd,
            "net_pnl_usd": net_usd,
            "r_multiple": r_mult,
            "hold_mins": int(pos.get("hold_mins", 0)),
            "date_ist": fmt_ist_date(now_ts),
            "date_utc": pos.get("date_utc") or datetime.fromtimestamp(now_ts, tz=timezone.utc).strftime("%Y-%m-%d"),
            "entry_time_ist": pos.get("entry_time_ist", fmt_ist_datetime(now_ts)),
            "exit_time_ist": fmt_ist_datetime(now_ts),
            "exit_reason": full_reason,
        }

        with HUB.lock:
            HUB.open_positions.pop(key, None)
            if not (acct.broker_type == "DELTA" and acct.is_live_authenticated):
                acct.wallet_balance_usd = round(float(acct.wallet_balance_usd) + net_usd, 2)
                acct.free_margin_usd = round(float(acct.free_margin_usd) + net_usd, 2)
            HUB.save_trade(closed_row)
            HUB.save_runtime_config()
            def_acct = HUB.get_default_account()
            is_primary_acct = (
                (def_acct is None)
                or (acct.id == def_acct.id)
                or (def_acct.mode == "PAUSED" or not def_acct.get_pair_cfg(symbol).get("enabled", True))
            )
            if is_primary_acct:
                m_sym = HUB.markets[symbol]
                bar_base_ts = (now_ts - 60) if close_ts is not None else ((now_ts // 60) * 60)
                # Prevent reopening another trade on the exact same 1m bar that just closed
                m_sym.last_close_bar_ts = bar_base_ts

                orig_ag = str(pos.get("orig_agent") or pos.get("setup_agent") or "")
                tf_lbl = str(pos.get("tf") or "5m")
                pat_cd_override = int(pos.get("pattern_cd_secs", 0) or 0)
                spec_cd = pat_cd_override if pat_cd_override > 0 else int(SPECIALIST_COOLDOWN_SECS.get(symbol, {}).get(tf_lbl, 0))
                if orig_ag and spec_cd > 0 and orig_ag not in ("INBOUND_WEBHOOK", "ADMIN_MANUAL"):
                    cd_key = f"{orig_ag}|{tf_lbl}"
                    m_sym.specialist_cd_until[cd_key] = max(
                        int(m_sym.specialist_cd_until.get(cd_key, 0)),
                        bar_base_ts + spec_cd,
                    )

                # Cycle-8 Alpha Hybrid Persistent Loss Cooldowns & Daily SL Circuit Breakers
                utc_d_close = datetime.fromtimestamp(bar_base_ts, tz=timezone.utc).strftime("%Y-%m-%d")
                risk_scale = (
                    max(0.5, float(acct.risk_usd or 5.0) / 5.0)
                    if acct.sizing_mode in ("RISK_USD", "MAX_RISK_USD")
                    else 1.0
                )
                is_meaningful_sl = (net_usd <= -2.8 * risk_scale) or ("STOP_LOSS" in full_reason and net_usd < 0)
                if pos.get("src") == "V3_L2":
                    if is_meaningful_sl:
                        m_sym.c8_day_sls_l2[utc_d_close] = int(m_sym.c8_day_sls_l2.get(utc_d_close, 0)) + 1
                        m_sym.c8_l2_sl_until = max(int(m_sym.c8_l2_sl_until), bar_base_ts + 25 * 60)
                        m_sym.cooldown_until_ts = max(int(m_sym.cooldown_until_ts), bar_base_ts + 25 * 60)
                else:
                    if is_meaningful_sl:
                        m_sym.c8_day_sls_pa[utc_d_close] = int(m_sym.c8_day_sls_pa.get(utc_d_close, 0)) + 1
                        gl_cd = int(PAIR_SPECS[symbol].get("post_loss_cd_secs", 3600))
                        pod_cd = int(PAIR_SPECS[symbol].get("pod_loss_cd_secs", 5400))
                        pod_id_c = str(pos.get("pod_id") or orig_ag or "")
                        m_sym.c8_pa_sl_until = max(int(m_sym.c8_pa_sl_until), bar_base_ts + gl_cd)
                        m_sym.cooldown_until_ts = max(int(m_sym.cooldown_until_ts), m_sym.c8_pa_sl_until)
                        if pod_id_c:
                            m_sym.c8_pod_sl_until[pod_id_c] = max(
                                int(m_sym.c8_pod_sl_until.get(pod_id_c, 0)),
                                bar_base_ts + pod_cd,
                            )
                HUB.save_runtime_config()

        print(
            f"[✅ CLOSED {symbol} ({acct.broker_type})] Account={acct.label} | {pos['direction']} Exit @ ${exit_px:.2f} ({full_reason}) "
            f"| Gross=${gross_usd:+.2f} | Net=${net_usd:+.2f} ({r_mult:+.2f}R)"
        )
        HUB.queue_close_telegram(closed_row, acct)

    def sync_all_accounts_positions(self):
        """Every 5 seconds, reconciles RAM open_positions and resting exchange SL/TP across LIVE Delta accounts."""
        with HUB.lock:
            accts = [a for a in HUB.accounts if a.broker_type == "DELTA" and a.is_live_authenticated]
        for acct in accts:
            acct.fetch_balance(force=False)
            pos_map = acct.fetch_open_positions_map()
            if pos_map is None:
                continue

            fill_queries: List[Tuple[str, int, int, int, str, float]] = []
            adopt_syms: List[str] = []
            now_sync = time.time()
            with HUB.lock:
                for sym in PAIRS:
                    ex_pos = pos_map.get(sym, {"size": 0})
                    sz = int(ex_pos.get("size", 0))
                    ram_pos = HUB.open_positions.get((acct.id, sym))
                    inflight_ts = HUB.opening_inflight.get((acct.id, sym), 0.0)
                    is_inflight = (now_sync - inflight_ts) < 25.0
                    if ram_pos is not None:
                        if sz == 0 or (abs(sz) < int(round(float(ram_pos["lots"])))):
                            c_side = "buy" if ram_pos.get("direction") == "SHORT" else "sell"
                            ref_px_q = float(HUB.markets[sym].last_price or ram_pos.get("entry_price") or 0.0)
                            fill_queries.append((sym, sz, int(ram_pos.get("entry_ts", 0)), int(round(float(ram_pos["lots"]))), c_side, ref_px_q))
                    elif sz != 0 and not is_inflight:
                        adopt_syms.append(sym)

            adopted_orders_by_sym: Dict[str, List[Dict[str, Any]]] = {}
            for sym in adopt_syms:
                pid = PAIR_SPECS[sym]["product_id"]
                ores = acct.request("GET", f"/v2/orders?product_ids={pid}&states=open,pending", tag=f"ADOPT_ORD_{sym}")
                if ores.get("success") and isinstance(ores.get("result"), list):
                    adopted_orders_by_sym[sym] = [
                        o for o in ores["result"]
                        if isinstance(o, dict) and (int(o.get("product_id") or 0) == pid or str(o.get("product_symbol") or "") == sym)
                    ]

            fills_by_sym: Dict[str, Optional[Dict[str, Any]]] = {}
            for sym, sz_q, e_ts, _lots, c_side, ref_px_q in fill_queries:
                fi = acct.fetch_latest_fill(sym, since_ts=e_ts, close_side=c_side, ref_px=ref_px_q)
                if fi is None and sz_q == 0:
                    time.sleep(0.35)
                    fi = acct.fetch_latest_fill(sym, since_ts=e_ts, close_side=c_side, ref_px=ref_px_q)
                fills_by_sym[sym] = fi

            with HUB.lock:
                now_adopt = time.time()
                for sym in PAIRS:
                    ex_pos = pos_map.get(sym, {"size": 0})
                    sz = int(ex_pos.get("size", 0))
                    key = (acct.id, sym)
                    ram_pos = HUB.open_positions.get(key)
                    if ram_pos is None:
                        if sz != 0 and (now_adopt - HUB.opening_inflight.get(key, 0.0)) >= 25.0:
                            spec = PAIR_SPECS[sym]
                            pcfg = acct.get_pair_cfg(sym)
                            dir_ad = "LONG" if sz > 0 else "SHORT"
                            s_m = 1.0 if dir_ad == "LONG" else -1.0
                            lots_ad = abs(sz)
                            e_px_ad = round_symbol_tick(sym, float(ex_pos.get("entry_price") or HUB.markets[sym].last_price or 0.0))
                            if e_px_ad > 0:
                                sl_oid_ad = None
                                sl_px_ad = 0.0
                                tp_oids_ad: List[Any] = []
                                tp_px_ad = 0.0
                                for o in adopted_orders_by_sym.get(sym, []):
                                    if not isinstance(o, dict):
                                        continue
                                    st_type = str(o.get("stop_order_type") or "").lower()
                                    o_type = str(o.get("order_type") or "").lower()
                                    if st_type == "stop_loss_order" or o.get("stop_price"):
                                        sl_oid_ad = o.get("id")
                                        try:
                                            sl_px_ad = round_symbol_tick(sym, float(o.get("stop_price") or 0.0))
                                        except Exception:
                                            sl_px_ad = 0.0
                                    elif o_type == "limit_order" and o.get("reduce_only"):
                                        if o.get("id"):
                                            tp_oids_ad.append(o.get("id"))
                                        try:
                                            tp_px_ad = round_symbol_tick(sym, float(o.get("limit_price") or 0.0))
                                        except Exception:
                                            pass
                                sl_dist_ad = round_symbol_tick(sym, abs(e_px_ad - sl_px_ad)) if sl_px_ad > 0 else float(spec["sl_min"])
                                sl_dist_ad = max(sl_dist_ad, float(spec["sl_min"]))
                                if sl_px_ad <= 0:
                                    sl_px_ad = round_symbol_tick(sym, e_px_ad - s_m * sl_dist_ad)
                                unit_q_ad = round(lots_ad * float(spec["lot_size"]), 5)
                                ent_ts_ad = int(time.time())
                                adopted_pos: Dict[str, Any] = {
                                    "id": int(time.time() * 1000) % 1000000,
                                    "account_id": acct.id,
                                    "account_label": acct.label,
                                    "broker_type": "DELTA",
                                    "broker_symbol": sym,
                                    "sizing_mode": acct.sizing_mode,
                                    "entry_is_maker": False,
                                    "maker_frac": 0.0,
                                    "point_value": float(pcfg["point_value"]),
                                    "tick_size": float(pcfg["tick_size"]),
                                    "symbol": sym,
                                    "direction": dir_ad,
                                    "tf": "5m",
                                    "setup_agent": "EXCHANGE_ADOPTED",
                                    "initiator": "EXCHANGE_SYNC",
                                    "orig_agent": "EXCHANGE_ADOPTED",
                                    "playbook": "ADOPTED_LIVE_POSITION",
                                    "chosen_from": "EXCHANGE_SYNC",
                                    "member_profiles": ["P3_FULL_20YR_NO_HALFCUT"],
                                    "david_twins_wr": 70.0,
                                    "david_twins_pf": 2.5,
                                    "eth_pre_sl_cut": False,
                                    "fast_24h_be": False,
                                    "pattern_cd_secs": 0,
                                    "outer_tp_r": round(abs(tp_px_ad - e_px_ad) / max(sl_dist_ad, 1e-6), 2) if tp_px_ad > 0 else 0.0,
                                    "sl_tier": "EXCHANGE_ADOPTED",
                                    "chart_entry_price": e_px_ad,
                                    "entry_price": e_px_ad,
                                    "current_price": HUB.markets[sym].last_price or e_px_ad,
                                    "init_sl": sl_px_ad,
                                    "cur_sl": sl_px_ad,
                                    "sl_price": sl_px_ad,
                                    "tp_price": tp_px_ad,
                                    "sl_dist": sl_dist_ad,
                                    "tp_dist": round(abs(tp_px_ad - e_px_ad), 2) if tp_px_ad > 0 else round(sl_dist_ad * 2.5, 2),
                                    "exit_sd": sl_dist_ad,
                                    "fee_be_pts": (((spec["taker_fee"] * 2.0) * DELTA_GST_MULT * e_px_ad) + (0.04 * sl_dist_ad)),
                                    "lots": lots_ad,
                                    "initial_lots": lots_ad,
                                    "unit_qty": unit_q_ad,
                                    "leverage": acct.get_effective_leverage(sym),
                                    "margin_usd": round(float(ex_pos.get("margin") or ((unit_q_ad * e_px_ad) / max(acct.get_effective_leverage(sym), 1))), 2),
                                    "entry_ts": ent_ts_ad,
                                    "entry_time_ist": fmt_ist_datetime(ent_ts_ad),
                                    "date_ist": fmt_ist_date(ent_ts_ad),
                                    "date_utc": datetime.fromtimestamp(ent_ts_ad, tz=timezone.utc).strftime("%Y-%m-%d"),
                                    "hold_mins": 0,
                                    "max_hold_mins": 360,
                                    "peak_fav": 0.0,
                                    "peak_bar": 0,
                                    "stage": 0,
                                    "stall_locked": False,
                                    "stage_reason": "STOP_LOSS",
                                    "sr_partial_done": False,
                                    "rev_partial_done": False,
                                    "active_partials": [],
                                    "realized_gross_usd": 0.0,
                                    "realized_fee_usd": 0.0,
                                    "partial_tags": [],
                                    "fee_usd": round(unit_q_ad * e_px_ad * spec["taker_fee"] * DELTA_GST_MULT, 2),
                                    "unrealized_pnl_usd": round(float(ex_pos.get("unrealized_pnl") or 0.0), 2),
                                    "r_multiple": 0.0,
                                    "sl_order_id": sl_oid_ad,
                                    "exchange_sl_price": sl_px_ad if sl_oid_ad else None,
                                    "sl_order_lots": lots_ad,
                                    "tp_order_ids": tp_oids_ad,
                                    "sr1h": 2.0,
                                    "sr_walls": [2.0, 3.0],
                                }
                                if not sl_oid_ad:
                                    acct.sync_exchange_sl(sym, dir_ad, lots_ad, sl_px_ad, adopted_pos)
                                HUB.open_positions[key] = adopted_pos
                                HUB.save_runtime_config()
                                print(f"[ADOPTED LIVE POS] {acct.label} {sym} {dir_ad} {lots_ad} Lots @ ${e_px_ad:.2f} | SL=${sl_px_ad:.2f} | TP=${tp_px_ad:.2f}")
                        continue
                    fill_info = fills_by_sym.get(sym)

                    if sz == 0:
                        px = float((fill_info or {}).get("price") or HUB.markets[sym].last_price or ram_pos["entry_price"])
                        is_mk = (fill_info or {}).get("role") == "maker"
                        if fill_info and float(fill_info.get("commission", 0.0) or 0.0) > 0:
                            ram_pos["exchange_fill_commission"] = float(fill_info["commission"])
                        f_oid = (fill_info or {}).get("order_id")
                        f_cid = (fill_info or {}).get("client_order_id") or ""
                        cur_sl = float(ram_pos.get("cur_sl") or ram_pos.get("init_sl") or 0.0)
                        s_mult = 1.0 if ram_pos.get("direction") == "LONG" else -1.0
                        mkt_px = float(HUB.markets[sym].last_price or px)
                        sl_tol = max(float(PAIR_SPECS[sym]["max_spread"]) * 2.5, float(ram_pos.get("sl_dist") or 0.0) * 0.20)
                        sl_reached = (cur_sl > 0.0) and ((s_mult * (px - cur_sl) <= sl_tol) or (s_mult * (mkt_px - cur_sl) <= 0.0))

                        if is_mk and ram_pos.get("is_c8_lifecycle"):
                            reason = "TP2_TARGET"
                            mirror_paper = True
                        elif is_mk and sym == "XAUTUSD":
                            reason = "SR_CEILING_TP"
                            mirror_paper = True
                        elif is_mk:
                            reason = "EXCHANGE_MAKER_TP"
                            mirror_paper = True
                        elif sl_reached:
                            reason = ram_pos.get("stage_reason") or "STOP_LOSS"
                            mirror_paper = True
                        else:
                            reason = "EXCHANGE_UNEXPECTED_FLAT"
                            mirror_paper = False

                        HUB.record_dispatch_log(
                            acct, "CLOSE", ram_pos.get("broker_symbol", sym), float(ram_pos["lots"]),
                            mirror_paper, 200,
                            f"[SYNC] Flat @ ${px:.2f} ({reason}) | SL=${cur_sl:.2f} | oid={f_oid} cid={f_cid}"
                        )
                        if not mirror_paper:
                            HUB.send_telegram_async(
                                f"⚠️ <b>UNEXPECTED EXCHANGE CLOSE ({sym})</b>\nAccount: {acct.label}\nFill: <code>${px:.2f}</code> vs Cur SL: <code>${cur_sl:.2f}</code>\nOrder: <code>{f_oid}</code> ({f_cid or 'no_cid'})\nPaper Delta kept open per strategy rules.",
                                kind="error",
                            )

                        closed_entry_ts = int(ram_pos.get("entry_ts", 0))
                        self.close_position(
                            acct, ram_pos, round(px, 2), reason,
                            is_maker=is_mk, already_flat_on_exchange=True,
                        )
                        # Mirror valid exchange SL/TP trigger onto any matching PAPER Delta account on the same trade
                        if mirror_paper:
                            for p_acct in list(HUB.accounts):
                                if p_acct.broker_type == "DELTA" and not p_acct.is_live_authenticated:
                                    p_pos = HUB.open_positions.get((p_acct.id, sym))
                                    if p_pos and int(p_pos.get("entry_ts", 0)) == closed_entry_ts:
                                        p_exit_px = float(p_pos.get("tp_price") or px) if is_mk else float(p_pos.get("cur_sl") or px)
                                        p_reason = reason if is_mk else (p_pos.get("stage_reason") or "STOP_LOSS")
                                        self.close_position(p_acct, p_pos, round(p_exit_px, 2), p_reason, is_maker=is_mk)
                    else:
                        ex_lots = abs(sz)
                        ram_lots_i = int(round(float(ram_pos["lots"])))
                        if ex_lots < ram_lots_i:
                            diff_lots = ram_lots_i - ex_lots
                            is_long = ram_pos["direction"] == "LONG"
                            s_mult = 1.0 if is_long else -1.0
                            e_px = float(ram_pos["entry_price"])
                            chart_e_px = float(ram_pos.get("chart_entry_price") or e_px)
                            exit_sd = float(ram_pos["exit_sd"])
                            cur_px = HUB.markets[sym].last_price or e_px
                            fill_px = (fill_info or {}).get("price")

                            matched_any = False
                            rem_diff = diff_lots
                            for p in ram_pos.get("active_partials", []):
                                if p["done"] or rem_diff <= 0:
                                    continue
                                take_i = min(int(round(float(p["lots"]))), rem_diff)
                                if take_i <= 0:
                                    continue
                                matched_any = True
                                p["done"] = True
                                if not p.get("is_final_tp"):
                                    ram_pos["tp1_filled"] = True
                                rem_diff -= take_i
                                p_px = float(fill_px or p["px"])
                                ram_pos["already_filled_on_exchange"] = True
                                self._record_partial_scale_out(
                                    acct, ram_pos, float(take_i), p_px, PAIR_SPECS[sym]["maker_fee"], p["name"]
                                )
                                ram_pos.pop("already_filled_on_exchange", None)
                                if p.get("stop_r") is not None:
                                    ns = round_symbol_tick(sym, chart_e_px + s_mult * float(p["stop_r"]) * exit_sd)
                                    if (ns > ram_pos["cur_sl"] and ns < cur_px) if is_long else (ns < ram_pos["cur_sl"] and ns > cur_px):
                                        ram_pos["cur_sl"] = ns
                                        ram_pos["sl_price"] = ns
                                        ram_pos["stage"] = max(ram_pos["stage"], 2)
                                        ram_pos["stage_reason"] = "SWING_TRAIL_WIN" if ram_pos.get("is_c8_lifecycle") else f"{p['name']}_FLOOR"
                                        acct.sync_exchange_sl(sym, ram_pos["direction"], ram_pos["lots"], ns, ram_pos)

                            if rem_diff > 0:
                                fallback_px = float(fill_px or ram_pos.get("tp_price") or cur_px)
                                ram_pos["already_filled_on_exchange"] = True
                                self._record_partial_scale_out(
                                    acct, ram_pos, float(rem_diff), fallback_px, PAIR_SPECS[sym]["maker_fee"],
                                    "MAKER_PARTIAL_TP" if not matched_any else "EXCHANGE_PARTIAL_FILL",
                                )
                                ram_pos.pop("already_filled_on_exchange", None)


ENGINE = UnifiedStrategyEngine()


# ==============================================================================
# DELTA EXCHANGE PUBLIC MARKET STREAMER (1s L2 + 1m CANDLE PRIMER FOR 3 ASSETS)
# ==============================================================================
def refresh_product_ids():
    url = f"{ENV_CFG['DELTA_BASE_URL']}/v2/products"
    req = urllib.request.Request(url, headers={"User-Agent": "SyndicateMultiBroker/4.0", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=8) as r:
            res = json.loads(r.read().decode("utf-8"))
            for p in res.get("result", []):
                sym = str(p.get("symbol", ""))
                if sym in PAIR_SPECS and p.get("id"):
                    PAIR_SPECS[sym]["product_id"] = int(p["id"])
                    try:
                        mk_r = float(p.get("maker_commission_rate") or 0.0)
                        tk_r = float(p.get("taker_commission_rate") or 0.0)
                        if 0.0 < mk_r < 0.01:
                            PAIR_SPECS[sym]["maker_fee"] = mk_r
                        if 0.0 < tk_r < 0.01:
                            PAIR_SPECS[sym]["taker_fee"] = tk_r
                    except Exception:
                        pass
            print(
                "[PRODUCTS] Verified Delta Exchange Product IDs & Fees:",
                {s: (PAIR_SPECS[s]["product_id"], PAIR_SPECS[s]["maker_fee"], PAIR_SPECS[s]["taker_fee"]) for s in PAIRS},
            )
    except Exception as e:
        print(f"[PRODUCTS] Using default Product IDs ({e})")


def fetch_l2_orderbook_public(symbol: str, depth: int = 20) -> Dict[str, Any]:
    url = f"{ENV_CFG['DELTA_BASE_URL']}/v2/l2orderbook/{symbol}"
    req = urllib.request.Request(url, headers={"User-Agent": "SyndicateMultiBroker/4.0", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=2.5) as r:
            res = json.loads(r.read().decode("utf-8"))
            if res.get("success") and "result" in res:
                book = res["result"]
                bids = [
                    [float(b["price"]), float(b["size"])] if isinstance(b, dict) else [float(b[0]), float(b[1])]
                    for b in book.get("buy", [])[:depth]
                ]
                asks = [
                    [float(a["price"]), float(a["size"])] if isinstance(a, dict) else [float(a[0]), float(a[1])]
                    for a in book.get("sell", [])[:depth]
                ]
                return {"success": True, "bids": bids, "asks": asks}
    except Exception:
        pass
    return {"success": False, "bids": [], "asks": []}


def _parse_delta_candles(raw_candles: Any, before_ts: int) -> List[Dict[str, Any]]:
    by_ts: Dict[int, Dict[str, Any]] = {}
    for c in (raw_candles or []):
        if isinstance(c, dict):
            ts_raw = int(c.get("time", c.get("timestamp", 0)) or 0)
            o_v, h_v, l_v, c_v = c.get("open", 0), c.get("high", 0), c.get("low", 0), c.get("close", 0)
            v_v = c.get("volume", 1.0)
        elif isinstance(c, (list, tuple)) and len(c) >= 6:
            ts_raw = int(c[0] or 0)
            o_v, h_v, l_v, c_v, v_v = c[1], c[2], c[3], c[4], c[5]
        else:
            continue
        if ts_raw > 10_000_000_000:
            ts_raw //= 1000
        if ts_raw <= 0 or ts_raw >= before_ts:
            continue
        by_ts[ts_raw] = {
            "time": ts_raw,
            "open": float(o_v),
            "high": float(h_v),
            "low": float(l_v),
            "close": float(c_v),
            "volume": max(1.0, float(v_v or 1.0)),
        }
    return [by_ts[k] for k in sorted(by_ts.keys())]


def prime_initial_candles_for_symbol(symbol: str, chunks: int = 12):
    """
    Primes:
      1) 24,000 completed 1m candles (~16.7 days) for 1m/5m execution & OWEN/ATLAS indicators
      2) Official completed 15m (1500), 30m (1500), 1h (1500), 4h (1000), and 1d (365) candles into
         `m.seed_tf_bars` so Cycle-8 `1D EMA20`, `4H EMA50`, and `15m/30m/1h EMA200` have 100% full-year
         convergence on second 1 of VPS boot (zero cold-start drift!).
    """
    try:
        cur_min_ts = (int(time.time()) // 60) * 60
        m = HUB.markets[symbol]

        # A. Prime Multi-Resolution Seed Bars for Cycle-8 Multi-TF PA + Next-Candle ML
        tf_seed_specs = [
            ("1d", 86400, 365),
            ("4h", 14400, 1000),
            ("1h", 3600, 1500),
            ("30m", 1800, 1500),
            ("15m", 900, 1500),
        ]
        seeded_counts: Dict[str, int] = {}
        for res_lbl, tf_sec, bar_cnt in tf_seed_specs:
            try:
                tf_end = (cur_min_ts // tf_sec) * tf_sec
                tf_start = tf_end - (bar_cnt * tf_sec)
                url_tf = (
                    f"{ENV_CFG['DELTA_BASE_URL']}/v2/history/candles"
                    f"?symbol={symbol}&resolution={res_lbl}&start={tf_start}&end={tf_end}"
                )
                req_tf = urllib.request.Request(
                    url_tf, headers={"User-Agent": "SyndicateMultiBroker/4.0", "Accept": "application/json"}
                )
                with urllib.request.urlopen(req_tf, timeout=10) as r_tf:
                    res_tf = json.loads(r_tf.read().decode("utf-8"))
                parsed_tf = _parse_delta_candles(res_tf.get("result", []), before_ts=tf_end)
                m.seed_tf_bars[res_lbl] = parsed_tf
                seeded_counts[res_lbl] = len(parsed_tf)
            except Exception as e_tf:
                print(f"[CANDLE PRIMER HTF] {symbol} {res_lbl} notice: {e_tf}")

        # B. Prime 24,000 Official Completed 1m Bars
        chunk_secs = 2000 * 60
        by_ts: Dict[int, Dict[str, Any]] = {}
        chunk_end = cur_min_ts
        for _ in range(max(1, int(chunks))):
            chunk_start = chunk_end - chunk_secs
            url = (
                f"{ENV_CFG['DELTA_BASE_URL']}/v2/history/candles"
                f"?symbol={symbol}&resolution=1m&start={chunk_start}&end={chunk_end}"
            )
            req = urllib.request.Request(
                url, headers={"User-Agent": "SyndicateMultiBroker/4.0", "Accept": "application/json"}
            )
            with urllib.request.urlopen(req, timeout=10) as r:
                res = json.loads(r.read().decode("utf-8"))
            for bar in _parse_delta_candles(res.get("result", []), before_ts=cur_min_ts):
                by_ts[bar["time"]] = bar
            chunk_end = chunk_start

        parsed = [by_ts[k] for k in sorted(by_ts.keys())]
        for bar in parsed:
            m.append_bar(bar)
        if parsed:
            m.last_closed_min_ts = int(parsed[-1]["time"])
            m.last_official_vol = max(1.0, float(parsed[-1]["volume"]))
        print(
            f"[CANDLE PRIMER] {symbol}: Primed {len(m.bars_1m)} 1m bars + HTF seeds {seeded_counts} (${m.last_price:.2f})."
        )
    except Exception as e:
        print(f"[CANDLE PRIMER] {symbol} notice: {e}")


def fetch_latest_closed_1m_candles(symbol: str, lookback_mins: int = 6) -> List[Dict[str, Any]]:
    cur_min_ts = (int(time.time()) // 60) * 60
    start_ts = cur_min_ts - max(2, int(lookback_mins)) * 60
    url = (
        f"{ENV_CFG['DELTA_BASE_URL']}/v2/history/candles"
        f"?symbol={symbol}&resolution=1m&start={start_ts}&end={cur_min_ts}"
    )
    req = urllib.request.Request(
        url, headers={"User-Agent": "SyndicateMultiBroker/4.0", "Accept": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=4.0) as r:
            res = json.loads(r.read().decode("utf-8"))
        return _parse_delta_candles(res.get("result", []), before_ts=cur_min_ts)
    except Exception:
        return []


def stream_3asset_l2_every_second():
    refresh_product_ids()
    with HUB.lock:
        startup_delta_accts = [a for a in HUB.accounts if a.broker_type == "DELTA" and a.is_live_authenticated]
    for da in startup_delta_accts:
        for sym_l in da.enabled_pairs:
            HUB.executor.submit(da.ensure_leverage, sym_l, True)
    for sym in PAIRS:
        prime_initial_candles_for_symbol(sym)
    ENGINE.sync_all_accounts_positions()
    for da in startup_delta_accts:
        for sym_l in da.enabled_pairs:
            with HUB.lock:
                is_flat_start = HUB.open_positions.get((da.id, sym_l)) is None
            if is_flat_start:
                HUB.executor.submit(da.sweep_residual_orders, sym_l, "STARTUP")

    last_sync_ts = time.time()
    sync_future = None
    tick_count = 0
    l2_pool = ThreadPoolExecutor(max_workers=6)

    while True:
        t0 = time.time()
        try:
            now_dt = datetime.now(timezone.utc)
            now_ts = int(now_dt.timestamp())
            now_min_ts = (now_ts // 60) * 60
            prev_closed_ts = now_min_ts - 60
            sec_in_min = now_dt.second

            l2_batch = dict(zip(PAIRS, l2_pool.map(fetch_l2_orderbook_public, PAIRS)))

            need_1m = [sym for sym in PAIRS if HUB.markets[sym].last_closed_min_ts < prev_closed_ts]
            official_1m_batch: Dict[str, List[Dict[str, Any]]] = {}
            if need_1m and sec_in_min >= 2:
                official_1m_batch = dict(zip(need_1m, l2_pool.map(fetch_latest_closed_1m_candles, need_1m)))

            for sym in PAIRS:
                m = HUB.markets[sym]
                l2 = l2_batch.get(sym, {})
                if l2.get("success") and l2["bids"] and l2["asks"]:
                    bids, asks = l2["bids"], l2["asks"]
                    m.update_l2(bids, asks)
                    mid_px = round((float(bids[0][0]) + float(asks[0][0])) / 2.0, 2)
                    m.last_price = mid_px
                    if float(m.l2_depth.get("spread", 0.0)) <= float(PAIR_SPECS[sym]["max_spread"]):
                        ENGINE.on_tick(sym, mid_px)

                    if m.cur_bar is None or now_min_ts != m.cur_min_ts:
                        if m.cur_bar is not None and m.cur_min_ts > 0:
                            fb_bar = dict(m.cur_bar)
                            fb_bar["volume"] = m.last_official_vol
                            m.prev_fallback_bar = fb_bar
                        m.cur_min = now_dt.minute
                        m.cur_min_ts = now_min_ts
                        m.cur_bar = {
                            "time": now_min_ts,
                            "open": mid_px,
                            "high": mid_px,
                            "low": mid_px,
                            "close": mid_px,
                            "volume": m.last_official_vol,
                        }
                    else:
                        m.cur_bar["high"] = max(m.cur_bar["high"], mid_px)
                        m.cur_bar["low"] = min(m.cur_bar["low"], mid_px)
                        m.cur_bar["close"] = mid_px

                if m.last_closed_min_ts < prev_closed_ts and sec_in_min >= 2:
                    closed_bars = official_1m_batch.get(sym, [])
                    if closed_bars:
                        if m.last_closed_min_ts == 0:
                            for b in closed_bars[:-1]:
                                m.append_bar(b)
                            last_b = closed_bars[-1]
                            m.last_closed_min_ts = int(last_b["time"])
                            m.last_official_vol = max(1.0, float(last_b["volume"]))
                            if last_b["time"] == prev_closed_ts:
                                ENGINE.on_bar_close(sym, last_b)
                        else:
                            for b in closed_bars:
                                b_ts = int(b["time"])
                                if m.last_closed_min_ts < b_ts <= prev_closed_ts:
                                    m.last_closed_min_ts = b_ts
                                    m.last_official_vol = max(1.0, float(b["volume"]))
                                    ENGINE.on_bar_close(sym, b)
                    elif sec_in_min >= 12 and m.prev_fallback_bar and m.prev_fallback_bar.get("time") == prev_closed_ts:
                        fb = dict(m.prev_fallback_bar)
                        fb["volume"] = m.last_official_vol
                        fb["is_fallback"] = True
                        m.last_closed_min_ts = prev_closed_ts
                        ENGINE.on_bar_close(sym, fb)

            tick_count += 1
            if tick_count % 30 == 0:
                snap = HUB.get_tickers_snapshot()
                print(
                    f"[1s 3-ASSET L2 RAM] GOLD=${snap['XAUTUSD']['price']:.2f} ({snap['XAUTUSD']['ratio']:.2f}x) | "
                    f"BTC=${snap['BTCUSD']['price']:.2f} ({snap['BTCUSD']['ratio']:.2f}x) | "
                    f"ETH=${snap['ETHUSD']['price']:.2f} ({snap['ETHUSD']['ratio']:.2f}x) | Open={len(HUB.open_positions)}"
                )

            with HUB.lock:
                live_delta_ids = {a.id for a in HUB.accounts if a.broker_type == "DELTA" and a.is_live_authenticated}
                has_live_delta_open = any(p.get("account_id") in live_delta_ids for p in HUB.open_positions.values())
            sync_interval = 1.0 if has_live_delta_open else 5.0
            if time.time() - last_sync_ts >= sync_interval:
                last_sync_ts = time.time()
                if sync_future is None or sync_future.done():
                    sync_future = HUB.executor.submit(ENGINE.sync_all_accounts_positions)
                HUB.check_ist_daily_summary()

        except Exception as e:
            print(f"[STREAM LOOP NOTICE] {e}")

        elapsed = time.time() - t0
        time.sleep(max(0.05, 1.0 - elapsed))


# ==============================================================================
# HTTP SERVER & MULTI-BROKER API (PORT 5061)
# ==============================================================================
def _build_account_from_payload(body: Dict[str, Any], existing: Optional[MultiBrokerAccountClient] = None) -> MultiBrokerAccountClient:
    merged: Dict[str, Any] = existing.to_storage_dict() if existing else {}
    secret_fields = {"api_key", "api_secret", "webhook_token", "webhook_secret", "tradovate_pass", "tradovate_sec"}
    for k, v in body.items():
        if k in secret_fields:
            if v is not None and str(v).strip() != "":
                merged[k] = str(v).strip()
        elif v is not None:
            merged[k] = v
    if "id" not in merged or not merged["id"]:
        merged["id"] = f"acct_{int(time.time()*1000)}"
    return MultiBrokerAccountClient(merged, ENV_CFG["DELTA_BASE_URL"])


def _canonicalize_symbol(raw_sym: str) -> Optional[str]:
    s = str(raw_sym or "").strip().upper()
    if s in PAIRS:
        return s
    aliases = {
        "GOLD": "XAUTUSD",
        "GOLDMICRO": "XAUTUSD",
        "XAUUSD": "XAUTUSD",
        "MGC": "XAUTUSD",
        "MGC1!": "XAUTUSD",
        "MGCZ6": "XAUTUSD",
        "MGCG7": "XAUTUSD",
        "GC": "XAUTUSD",
        "GC1!": "XAUTUSD",
        "GCZ6": "XAUTUSD",
        "GCG7": "XAUTUSD",
        "BTC": "BTCUSD",
        "BTCUSDT": "BTCUSD",
        "MBT": "BTCUSD",
        "MBT1!": "BTCUSD",
        "MBTZ6": "BTCUSD",
        "MBTF7": "BTCUSD",
        "ETH": "ETHUSD",
        "ETHUSDT": "ETHUSD",
        "MET": "ETHUSD",
        "MET1!": "ETHUSD",
        "METZ6": "ETHUSD",
        "METF7": "ETHUSD",
    }
    if s in aliases:
        return aliases[s]
    if re.match(r"^(MGC|GC)[FGHJKMNQUVXZ]\d{1,2}$", s) or s.startswith(("XAU", "GOLD")):
        return "XAUTUSD"
    if re.match(r"^(MBT|BTC)[FGHJKMNQUVXZ]\d{1,2}$", s) or s.startswith("BTC"):
        return "BTCUSD"
    if re.match(r"^(MET|ETH)[FGHJKMNQUVXZ]\d{1,2}$", s) or s.startswith("ETH"):
        return "ETHUSD"
    return None


class UnifiedJournalHTTPHandler(SimpleHTTPRequestHandler):
    def log_message(self, format: str, *args: Any):
        if args and isinstance(args[0], str) and (
            "/api/public/" in args[0] or "/api/admin/overview" in args[0] or "/api/bridge/poll" in args[0]
        ):
            return
        super().log_message(format, *args)

    def _send_json(self, payload: Any, code: int = 200, extra_headers: Optional[Dict[str, str]] = None):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}

    def _is_authenticated(self) -> bool:
        cookie_hdr = self.headers.get("Cookie", "")
        if not cookie_hdr:
            return False
        c = SimpleCookie()
        try:
            c.load(cookie_hdr)
        except Exception:
            return False
        morsel = c.get("syndicate_admin_token_5061")
        if not morsel:
            return False
        tok = morsel.value
        with HUB.lock:
            exp = HUB.active_sessions.get(tok)
            if exp and exp > time.time():
                return True
            HUB.active_sessions.pop(tok, None)
            return False

    def _find_bridge_account(self, tok: str) -> Optional[MultiBrokerAccountClient]:
        t = str(tok or "").strip()
        if not t:
            return None
        with HUB.lock:
            for a in HUB.accounts:
                if a.broker_type == "MT5_API" and a.bridge_token and hmac.compare_digest(a.bridge_token, t):
                    return a
        return None

    def _serve_html_file(self, filename: str):
        fpath = os.path.join(BASE_DIR, filename)
        if not os.path.exists(fpath):
            self.send_error(404, f"{filename} not found")
            return
        with open(fpath, "rb") as f:
            content = f.read()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(content)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path in ("/", "/dashboard", "/index.html", "/live_journal_multibroker.html", "/live_journal_port5061.html", "/live_journal_unified.html"):
            self._serve_html_file("live_journal_multibroker.html")
            return

        if path in ("/agents", "/agents/", "/agents.html"):
            self._serve_html_file("agents.html")
            return

        if path in ("/backtest", "/backtest/", "/backtest_UNIFIED_3ASSET_PORT5061_MASTER_REPORT.html"):
            if path in ("/backtest", "/backtest/") and os.path.exists(os.path.join(BASE_DIR, "backtest_GOLD_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html")):
                self._serve_html_file("backtest_GOLD_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html")
            elif os.path.exists(os.path.join(BASE_DIR, "backtest_UNIFIED_3ASSET_PORT5061_MASTER_REPORT.html")):
                self._serve_html_file("backtest_UNIFIED_3ASSET_PORT5061_MASTER_REPORT.html")
            else:
                self._serve_html_file("backtest_GOLD_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html")
            return

        if path in ("/backtest/eth", "/backtest_ETH_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html"):
            self._serve_html_file("backtest_ETH_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html")
            return

        if path in ("/backtest/gold", "/backtest_GOLD_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html"):
            self._serve_html_file("backtest_GOLD_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html")
            return

        if path in ("/backtest/btc", "/backtest_BTC_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html"):
            self._serve_html_file("backtest_BTC_1YEAR_C8_ALPHA_HYBRID_PORT5061_REPORT.html")
            return

        if path in (
            "/backtest_GOLD_OCT8_PORT5061_INSTITUTIONAL_REPORT.html",
            "/backtest_BTC_OCT8_PORT5061_INSTITUTIONAL_REPORT.html",
            "/backtest_ETH_OCT8_PORT5061_INSTITUTIONAL_REPORT.html",
        ):
            self._serve_html_file(path.lstrip("/"))
            return

        if path == "/api/public/status":
            is_auth = self._is_authenticated()
            with HUB.lock:
                def_acct = HUB.get_default_account()
                pub_open = [
                    dict(p)
                    for (aid, _), p in HUB.open_positions.items()
                    if def_acct is not None and aid == def_acct.id and p.get("broker_type", "DELTA") == "DELTA"
                ]
                pub_acct_meta = {
                    "label": def_acct.label if def_acct else "Primary Delta Account",
                    "broker_type": "DELTA",
                    "sizing_mode": def_acct.sizing_mode if def_acct else "RISK_USD",
                    "risk_usd": round(def_acct.risk_usd, 2) if def_acct else 5.0,
                    "leverage": int(def_acct.leverage) if def_acct else 100,
                    "mode": def_acct.mode if def_acct else "PAPER",
                }
                payload = {
                    "server_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                    "port": ENV_CFG["PORT"],
                    "authenticated": is_auth,
                    "engine_paused": HUB.engine_paused,
                    "c8_enable_l2_coexec": HUB.c8_enable_l2_coexec,
                    "pair_states": dict(HUB.pair_states),
                    "pair_allow_1m": dict(HUB.pair_allow_1m),
                    "c8_status": HUB.get_c8_status_snapshot(),
                    "public_account": pub_acct_meta,
                    "tickers": HUB.get_tickers_snapshot(public_only=True),
                    "open_positions": pub_open,
                }
            self._send_json(payload)
            return

        if path == "/api/public/trades":
            with HUB.lock:
                def_acct = HUB.get_default_account()
                if def_acct is None:
                    pub_trades = []
                else:
                    pub_trades = []
                    for seq_idx, t in enumerate(
                        (
                            tr for tr in HUB.closed_trades
                            if (tr.get("account_id") == def_acct.id and tr.get("broker_type", "DELTA") == "DELTA")
                            or (not tr.get("account_id") and tr.get("broker_type", "DELTA") == "DELTA")
                        ),
                        1,
                    ):
                        row = dict(t)
                        row["global_id"] = row.get("id", seq_idx)
                        row["id"] = seq_idx
                        pub_trades.append(row)
            self._send_json(pub_trades)
            return

        if path == "/api/bridge/poll":
            qs = parse_qs(parsed.query)
            tok = qs.get("token", [""])[0] or self.headers.get("X-Bridge-Token", "")
            acct = self._find_bridge_account(tok)
            if not acct:
                self._send_json({"success": False, "error": "Invalid MT5 bridge token"}, code=401)
                return
            acct.last_bridge_heartbeat_ts = time.time()
            cmds = HUB.pop_bridge_cmds(acct.id)
            self._send_json({"success": True, "account_id": acct.id, "commands": cmds, "server_ts": int(time.time())})
            return

        if path == "/api/admin/overview":
            if not self._is_authenticated():
                self._send_json({"error": "Unauthorized"}, code=401)
                return
            qs = parse_qs(parsed.query)
            req_acct = qs.get("account_id", ["DEFAULT"])[0]
            with HUB.lock:
                def_acct = HUB.get_default_account()
                def_id = def_acct.id if def_acct else (HUB.accounts[0].id if HUB.accounts else "acct_default")
                target_id = def_id if req_acct == "DEFAULT" else req_acct
                raw_open = [dict(p) for p in HUB.open_positions.values()]
                raw_closed = [dict(t) for t in HUB.closed_trades]
                today_ist = fmt_ist_date()
                account_summaries: Dict[str, Dict[str, Any]] = {}
                for a in HUB.accounts:
                    a_tr = [
                        t for t in raw_closed
                        if t.get("account_id") == a.id or (not t.get("account_id") and a.id == def_id)
                    ]
                    a_open = [p for p in raw_open if p.get("account_id") == a.id]
                    a_today = [t for t in a_tr if t.get("date_ist") == today_ist]
                    account_summaries[a.id] = {
                        "trades": len(a_tr),
                        "wins": sum(1 for t in a_tr if float(t.get("net_pnl_usd", 0)) > 0),
                        "open_count": len(a_open),
                        "gross_pnl_usd": round(sum(float(t.get("gross_pnl_usd", 0)) for t in a_tr), 2),
                        "fee_usd": round(sum(float(t.get("fee_usd", 0)) for t in a_tr), 2),
                        "net_pnl_usd": round(sum(float(t.get("net_pnl_usd", 0)) for t in a_tr), 2),
                        "today_net_usd": round(sum(float(t.get("net_pnl_usd", 0)) for t in a_today), 2),
                    }
                all_open = list(raw_open)
                all_closed = list(raw_closed)
                if req_acct != "ALL_ACCOUNTS":
                    all_open = [p for p in all_open if p.get("account_id") == target_id]
                    scoped_closed = []
                    for seq_idx, t in enumerate(
                        (
                            tr for tr in all_closed
                            if tr.get("account_id") == target_id or (not tr.get("account_id") and target_id == def_id)
                        ),
                        1,
                    ):
                        row = dict(t)
                        row["global_id"] = row.get("id", seq_idx)
                        row["id"] = seq_idx
                        scoped_closed.append(row)
                    all_closed = scoped_closed
                payload = {
                    "accounts": [a.to_public_dict() for a in HUB.accounts],
                    "account_summaries": account_summaries,
                    "default_account_id": def_id,
                    "selected_account_id": target_id if req_acct != "ALL_ACCOUNTS" else "ALL_ACCOUNTS",
                    "open_positions": all_open,
                    "closed_trades": all_closed,
                    "pair_states": dict(HUB.pair_states),
                    "pair_allow_1m": dict(HUB.pair_allow_1m),
                    "c8_enable_l2_coexec": HUB.c8_enable_l2_coexec,
                    "c8_status": HUB.get_c8_status_snapshot(),
                    "tickers": HUB.get_tickers_snapshot(public_only=False, account_id=req_acct),
                    "engine_paused": HUB.engine_paused,
                }
            self._send_json(payload)
            return

        if path == "/api/admin/dispatch_logs":
            if not self._is_authenticated():
                self._send_json({"error": "Unauthorized"}, code=401)
                return
            qs = parse_qs(parsed.query)
            req_acct = qs.get("account_id", [""])[0]
            with HUB.lock:
                logs_list = list(HUB.dispatch_logs)
                if req_acct and req_acct not in ("ALL", "ALL_ACCOUNTS"):
                    def_acct = HUB.get_default_account()
                    tid = (def_acct.id if (req_acct == "DEFAULT" and def_acct) else req_acct)
                    logs_list = [l for l in logs_list if l.get("account_id") == tid]
                self._send_json({
                    "logs": logs_list,
                    "inbound_webhook_token": HUB.inbound_webhook_token,
                    "port": ENV_CFG["PORT"],
                })
            return

        if path == "/api/admin/parity":
            if not self._is_authenticated():
                self._send_json({"error": "Unauthorized"}, code=401)
                return
            self._send_json({
                "XAUTUSD": {
                    "strategy": "PORT 5061 CYCLE-8 V3 · GOLD (G6 Gatekeeper + 15m/30m/1h/4h Multi-Pod PA + Frozen Next-Candle ML + Live L2 Hostility Veto + Co-Exec V3_L2 <= 7/day)",
                    "sl_mode": "Shared Preset SL Across All Delta Accounts ($0.01 Tick, $11.0–$32.0 BASE / $10.5–$28.0 SCALP, 1.80x/1.70x ATR) + 60m Global / 120m Pod CD + Max 2 PA SLs/Day + Max 10T / -$28 Daily Guard",
                    "exits": "Shared Preset TP1 (40% @ 1.55R BASE / 60% @ 1.20R SCALP -> +0.30R SL) + Shared Preset TP2 (3.80R / 2.25R) + Closed-1m BE (0.78R->+0.20R), Deep Ratchets (2.15R/2.85R), 1.45x/1.05x ATR Trail, Hold 510m/720m & Fri 20:50 UTC Close",
                    "parity_ok": True,
                },
                "BTCUSD": {
                    "strategy": "PORT 5061 CYCLE-8 V4 · BITCOIN (15m/30m/1h Multi-Pod PA + CHOP < 55 + VZ < 3.0 + Frozen Next-Candle ML p_align >= 0.47 + Live L2 Hostility Veto + Co-Exec V3_L2)",
                    "sl_mode": "Shared Preset SL Across All Delta Accounts ($0.50 Tick, 0.65%–2.00% Price, 2.10x ATR) + 60m Global / 90m Pod Cooldown + Max 3 PA SLs/Day + Conviction Scale (0.80x–1.65x)",
                    "exits": "Shared Preset TP1 (40% @ 1.60R -> +0.30R SL) + Shared Preset TP2 (60% @ 2.80R) + Closed-1m BE (0.95R->+0.22R), Deep Ratchets (2.10R->1.30R / 3.00R->2.15R), 1.35x/1.10x ATR Trail & Hold 720m/1440m",
                    "parity_ok": True,
                },
                "ETHUSD": {
                    "strategy": "PORT 5061 CYCLE-8 V4 · ETHEREUM (15m/30m/1h/4h Multi-Pod PA + Frozen Next-Candle ML p_align >= 0.47 + Live L2 Hostility Veto + Co-Exec V3_L2)",
                    "sl_mode": "Shared Preset SL Across All Delta Accounts ($0.05 Tick, 0.55%–1.60% Price, 2.10x ATR) + 60m Global / 90m Pod Cooldown + Max 2 PA SLs/Day + Conviction Scale (0.75x–1.70x)",
                    "exits": "Shared Preset TP1 (30% @ 1.60R -> +0.30R SL) + Shared Preset TP2 (70% @ 4.00R) + Closed-1m BE (0.95R->+0.22R), Deep Ratchets (2.10R->1.30R / 3.00R->2.15R), 1.50x/1.10x ATR Trail & Hold 600m/1440m",
                    "parity_ok": True,
                },
            })
            return

        if path == "/api/admin/telegram":
            if not self._is_authenticated():
                self._send_json({"error": "Unauthorized"}, code=401)
                return
            with HUB.lock:
                tg = HUB.telegram
                self._send_json({
                    "bot_token_masked": mask_secret(tg.get("bot_token", ""), "tg_"),
                    "chat_id": tg.get("chat_id", ""),
                    "daily_summary_ist": tg.get("daily_summary_ist", "23:55"),
                    "alert_scope": str(tg.get("alert_scope", "DEFAULT_ONLY")),
                    "alert_open": bool(tg.get("alert_open", True)),
                    "alert_partial": bool(tg.get("alert_partial", True)),
                    "alert_close": bool(tg.get("alert_close", True)),
                    "alert_daily": bool(tg.get("alert_daily", True)),
                    "alert_error": bool(tg.get("alert_error", True)),
                })
            return

        self.send_error(404, "Endpoint not found")

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        body = self._read_json_body()

        if path == "/api/auth/login":
            pwd = str(body.get("password", ""))
            client_ip = str(self.client_address[0] if self.client_address else "unknown")
            with HUB.lock:
                now_f = time.time()
                recent_fails = [t for t in HUB.login_failures.get(client_ip, []) if now_f - t < 60.0]
                if len(recent_fails) >= 8:
                    HUB.login_failures[client_ip] = recent_fails
                    self._send_json({"success": False, "error": "Too many login attempts. Wait 60 seconds."}, code=429)
                    return
                if hmac.compare_digest(pwd, HUB.admin_password):
                    HUB.login_failures.pop(client_ip, None)
                    tok = secrets.token_urlsafe(32)
                    HUB.active_sessions[tok] = now_f + 86400 * 7
                    cookie = f"syndicate_admin_token_5061={tok}; HttpOnly; Path=/; Max-Age=604800; SameSite=Lax"
                    self._send_json({"success": True}, extra_headers={"Set-Cookie": cookie})
                    return
                recent_fails.append(now_f)
                HUB.login_failures[client_ip] = recent_fails
            self._send_json({"success": False, "error": "Invalid admin password"}, code=401)
            return

        if path == "/api/auth/logout":
            cookie_hdr = self.headers.get("Cookie", "")
            if cookie_hdr:
                c_jar = SimpleCookie()
                try:
                    c_jar.load(cookie_hdr)
                    morsel = c_jar.get("syndicate_admin_token_5061")
                    if morsel:
                        with HUB.lock:
                            HUB.active_sessions.pop(morsel.value, None)
                except Exception:
                    pass
            cookie = "syndicate_admin_token_5061=; HttpOnly; Path=/; Max-Age=0; SameSite=Lax"
            self._send_json({"success": True}, extra_headers={"Set-Cookie": cookie})
            return

        # MT5 Bridge Report Endpoint (Token Authenticated)
        if path == "/api/bridge/report":
            qs = parse_qs(parsed.query)
            tok = str(body.get("bridge_token") or qs.get("token", [""])[0] or self.headers.get("X-Bridge-Token") or "")
            acct = self._find_bridge_account(tok)
            if not acct:
                self._send_json({"success": False, "error": "Invalid MT5 bridge token"}, code=401)
                return
            acct.last_bridge_heartbeat_ts = time.time()
            with HUB.lock:
                cfg_dirty = False
                if body.get("wallet_balance_usd") is not None:
                    acct.wallet_balance_usd = round(float(body["wallet_balance_usd"]), 2)
                if body.get("free_margin_usd") is not None:
                    acct.free_margin_usd = round(float(body["free_margin_usd"]), 2)
                if isinstance(body.get("pair_specs"), dict):
                    for c_sym, sp_d in body["pair_specs"].items():
                        if c_sym in PAIRS and isinstance(sp_d, dict):
                            cur_pc = acct.pair_configs.get(c_sym)
                            if cur_pc is not None:
                                new_bsym = sanitize_broker_symbol(sp_d.get("symbol"), cur_pc["symbol"])
                                new_pv = float(sp_d.get("point_value") or cur_pc["point_value"])
                                new_tk = float(sp_d.get("tick_size") or cur_pc["tick_size"])
                                if new_bsym != cur_pc["symbol"] or (new_pv > 0 and abs(new_pv - cur_pc["point_value"]) > 1e-6) or (new_tk > 0 and abs(new_tk - cur_pc["tick_size"]) > 1e-6):
                                    cur_pc["symbol"] = new_bsym
                                    if new_pv > 0:
                                        cur_pc["point_value"] = round(new_pv, 6)
                                    if new_tk > 0:
                                        cur_pc["tick_size"] = round(new_tk, 6)
                                    cfg_dirty = True
                if cfg_dirty:
                    HUB.save_runtime_config()
                rep_sym = _canonicalize_symbol(str(body.get("canonical_symbol") or body.get("symbol") or ""))
                if rep_sym and (acct.id, rep_sym) in HUB.open_positions:
                    pos = HUB.open_positions[(acct.id, rep_sym)]
                    if body.get("fill_price"):
                        try:
                            fpx = round(float(body["fill_price"]), 2)
                            if fpx > 0:
                                pos["broker_fill_price"] = fpx
                        except Exception:
                            pass
                    if body.get("closed") and body.get("close_price"):
                        try:
                            cpx = round(float(body["close_price"]), 2)
                            if body.get("mt5_profit_usd") is not None:
                                pos["mt5_reported_gross_usd"] = float(body["mt5_profit_usd"])
                            if body.get("mt5_fee_usd") is not None:
                                pos["mt5_reported_fee_usd"] = abs(float(body["mt5_fee_usd"]))
                            ENGINE.close_position(acct, pos, cpx, str(body.get("reason") or "MT5_BROKER_EXIT"), already_flat_on_exchange=True)
                        except Exception:
                            pass
            self._send_json({"success": True})
            return

        # Inbound Signal Webhook (Token Protected)
        if path == "/api/webhook/inbound":
            tok = str(body.get("token") or self.headers.get("X-Webhook-Token") or "")
            if not tok or not hmac.compare_digest(tok, HUB.inbound_webhook_token):
                self._send_json({"success": False, "error": "Invalid inbound webhook token"}, code=401)
                return
            canon_sym = _canonicalize_symbol(str(body.get("symbol", "")))
            if not canon_sym:
                self._send_json({"success": False, "error": "Unknown symbol (use XAUTUSD/BTCUSD/ETHUSD/GOLD/MGCZ6)"}, code=400)
                return
            raw_act = str(body.get("action") or body.get("direction") or body.get("data") or "").strip().upper()
            target_acct_id = str(body.get("account_id") or "").strip()

            with HUB.lock:
                ref_px = HUB.markets[canon_sym].last_price or float(body.get("price") or 0.0)
                if ref_px <= 0:
                    ref_px = 4100.0 if canon_sym == "XAUTUSD" else (95000.0 if canon_sym == "BTCUSD" else 3300.0)
                if raw_act in ("CLOSE", "EXIT", "FLATTEN"):
                    closed_cnt = 0
                    for (aid, sym), pos in list(HUB.open_positions.items()):
                        if sym == canon_sym and (not target_acct_id or aid == target_acct_id):
                            acct = next((a for a in HUB.accounts if a.id == aid), None)
                            if acct:
                                ENGINE.close_position(acct, pos, round(ref_px, 2), "INBOUND_WEBHOOK_CLOSE")
                                closed_cnt += 1
                    self._send_json({"success": True, "action": "CLOSE", "symbol": canon_sym, "closed": closed_cnt})
                    return

                direction = "LONG" if raw_act in ("BUY", "LONG") else ("SHORT" if raw_act in ("SELL", "SHORT") else "")
                if not direction:
                    self._send_json({"success": False, "error": "Invalid action/direction (use BUY, SELL, or CLOSE)"}, code=400)
                    return

                default_sl = 5.0 if canon_sym == "XAUTUSD" else (350.0 if canon_sym == "BTCUSD" else 18.0)
                sl_dist = float(body.get("sl_dist") or default_sl)
                tp_dist = float(body.get("tp_dist") or (sl_dist * 2.5))
                accts = [
                    a for a in HUB.accounts
                    if a.mode != "PAUSED"
                    and a.get_pair_cfg(canon_sym).get("enabled", False)
                    and (a.id, canon_sym) not in HUB.open_positions
                    and (not target_acct_id or a.id == target_acct_id)
                ]
                sig = {
                    "symbol": canon_sym,
                    "direction": direction,
                    "tf": "WEBHOOK",
                    "setup_agent": str(body.get("agent") or "INBOUND_WEBHOOK"),
                    "orig_agent": "INBOUND_WEBHOOK",
                    "playbook": "INBOUND_WEBHOOK",
                    "sl_dist": sl_dist,
                    "exit_sd": sl_dist,
                    "sl_tier": "WEBHOOK_SIGNAL",
                    "max_hold_mins": int(body.get("max_hold_mins") or 240),
                    "partials_spec": [],
                    "outer_tp_r": round(tp_dist / max(sl_dist, 1e-6), 4) if tp_dist > 0 else 0.0,
                    "sr_info": {
                        "tp_price": round(ref_px + (tp_dist if direction == "LONG" else -tp_dist), 2),
                        "tp_dist": tp_dist,
                        "sr_walls": [],
                        "sr1h": 1.0,
                    },
                }
            if accts:
                ENGINE.dispatch_entry_parallel(sig, accts, ref_px)
            self._send_json({"success": True, "action": direction, "symbol": canon_sym, "dispatched_accounts": len(accts)})
            return

        # All remaining POST endpoints require Admin authentication
        if not self._is_authenticated():
            self._send_json({"success": False, "error": "Unauthorized"}, code=401)
            return

        if path == "/api/auth/change_password":
            cur = str(body.get("current_password", ""))
            nw = str(body.get("new_password", ""))
            with HUB.lock:
                if not hmac.compare_digest(cur, HUB.admin_password):
                    self._send_json({"success": False, "error": "Current password incorrect"}, code=400)
                    return
                if len(nw) < 8:
                    self._send_json({"success": False, "error": "New password must be at least 8 characters"}, code=400)
                    return
                HUB.admin_password = nw
                HUB.save_runtime_config()
            self._send_json({"success": True})
            return

        if path == "/api/admin/webhooks/rotate_inbound":
            with HUB.lock:
                HUB.inbound_webhook_token = secrets.token_urlsafe(24)
                HUB.save_runtime_config()
                tok = HUB.inbound_webhook_token
            self._send_json({"success": True, "inbound_webhook_token": tok})
            return

        if path == "/api/admin/pairs/toggle":
            pair = str(body.get("pair", "")).upper()
            with HUB.lock:
                if pair == "ALL":
                    HUB.engine_paused = not HUB.engine_paused
                    for s in PAIRS:
                        HUB.pair_states[s] = "PAUSED" if HUB.engine_paused else "RUNNING"
                elif pair in PAIRS:
                    HUB.pair_states[pair] = "PAUSED" if HUB.pair_states.get(pair) == "RUNNING" else "RUNNING"
                HUB.save_runtime_config()
            self._send_json({"success": True, "engine_paused": HUB.engine_paused, "pair_states": HUB.pair_states})
            return

        if path == "/api/admin/pairs/toggle_1m":
            pair = str(body.get("pair", "")).upper()
            if pair not in PAIRS:
                self._send_json({"success": False, "error": "Invalid pair"}, code=400)
                return
            with HUB.lock:
                if "allow_1m" in body:
                    HUB.pair_allow_1m[pair] = bool(body["allow_1m"])
                else:
                    HUB.pair_allow_1m[pair] = not bool(HUB.pair_allow_1m.get(pair, True))
                HUB.save_runtime_config()
                c8_snap = HUB.get_c8_status_snapshot()
            self._send_json({"success": True, "pair_allow_1m": dict(HUB.pair_allow_1m), "c8_status": c8_snap})
            return

        if path == "/api/admin/c8/toggle_l2_coexec":
            with HUB.lock:
                if "enabled" in body:
                    HUB.c8_enable_l2_coexec = bool(body["enabled"])
                else:
                    HUB.c8_enable_l2_coexec = not bool(HUB.c8_enable_l2_coexec)
                HUB.save_runtime_config()
                c8_snap = HUB.get_c8_status_snapshot()
            self._send_json({"success": True, "c8_enable_l2_coexec": HUB.c8_enable_l2_coexec, "c8_status": c8_snap})
            return

        if path == "/api/admin/c8/reset_cooldowns":
            pair = str(body.get("pair", "ALL")).upper()
            targets = list(PAIRS) if pair == "ALL" else ([pair] if pair in PAIRS else [])
            if not targets:
                self._send_json({"success": False, "error": "Invalid pair (use ALL, XAUTUSD, BTCUSD, or ETHUSD)"}, code=400)
                return
            with HUB.lock:
                for s in targets:
                    m_s = HUB.markets[s]
                    m_s.cooldown_until_ts = 0
                    m_s.c8_pa_sl_until = 0
                    m_s.c8_l2_sl_until = 0
                    m_s.c8_pod_sl_until.clear()
                    m_s.specialist_cd_until.clear()
                    if bool(body.get("reset_daily_sl_caps", True)):
                        m_s.c8_day_sls_pa.clear()
                        m_s.c8_day_sls_l2.clear()
                HUB.save_runtime_config()
                c8_snap = HUB.get_c8_status_snapshot()
            self._send_json({"success": True, "cleared": targets, "c8_status": c8_snap})
            return

        if path == "/api/admin/manual_signal":
            canon_sym = _canonicalize_symbol(str(body.get("symbol", "")))
            if not canon_sym:
                self._send_json({"success": False, "error": "Invalid symbol"}, code=400)
                return
            raw_act = str(body.get("action", "")).strip().upper()
            target_acct_id = str(body.get("account_id") or "").strip()
            if target_acct_id in ("ALL", "ALL_ACCOUNTS"):
                target_acct_id = ""
            elif target_acct_id == "DEFAULT":
                def_a = HUB.get_default_account()
                target_acct_id = def_a.id if def_a else ""

            with HUB.lock:
                ref_px = HUB.markets[canon_sym].last_price or float(body.get("price") or 0.0)
                if ref_px <= 0:
                    ref_px = 4120.0 if canon_sym == "XAUTUSD" else (95000.0 if canon_sym == "BTCUSD" else 3300.0)
                if raw_act in ("CLOSE", "EXIT", "FLATTEN"):
                    closed_cnt = 0
                    for (aid, sym), pos in list(HUB.open_positions.items()):
                        if sym == canon_sym and (not target_acct_id or aid == target_acct_id):
                            acct = next((a for a in HUB.accounts if a.id == aid), None)
                            if acct:
                                ENGINE.close_position(acct, pos, round(ref_px, 2), "ADMIN_MANUAL_CLOSE")
                                closed_cnt += 1
                    self._send_json({"success": True, "action": "CLOSE", "symbol": canon_sym, "closed": closed_cnt})
                    return

                direction = "LONG" if raw_act in ("BUY", "LONG") else ("SHORT" if raw_act in ("SELL", "SHORT") else "")
                if not direction:
                    self._send_json({"success": False, "error": "Invalid action (use BUY, SELL, or CLOSE)"}, code=400)
                    return

                default_sl = 5.0 if canon_sym == "XAUTUSD" else (350.0 if canon_sym == "BTCUSD" else 18.0)
                sl_dist = float(body.get("sl_dist") or default_sl)
                tp_dist = float(body.get("tp_dist") or (sl_dist * 2.5))
                accts = [
                    a for a in HUB.accounts
                    if a.mode != "PAUSED"
                    and a.get_pair_cfg(canon_sym).get("enabled", False)
                    and (a.id, canon_sym) not in HUB.open_positions
                    and (not target_acct_id or a.id == target_acct_id)
                ]
                sig = {
                    "symbol": canon_sym,
                    "direction": direction,
                    "tf": "MANUAL",
                    "setup_agent": "ADMIN_MANUAL",
                    "initiator": "ADMIN_MANUAL",
                    "orig_agent": "ADMIN_MANUAL",
                    "playbook": "ADMIN_MANUAL_DISPATCH",
                    "sl_dist": sl_dist,
                    "exit_sd": sl_dist,
                    "sl_tier": "MANUAL_SIGNAL",
                    "max_hold_mins": int(body.get("max_hold_mins") or 240),
                    "partials_spec": [],
                    "outer_tp_r": round(tp_dist / max(sl_dist, 1e-6), 4) if tp_dist > 0 else 0.0,
                    "sr_info": {
                        "tp_price": round(ref_px + (tp_dist if direction == "LONG" else -tp_dist), 2),
                        "tp_dist": tp_dist,
                        "sr_walls": [],
                        "sr1h": 1.0,
                    },
                }
            if accts:
                ENGINE.dispatch_entry_parallel(sig, accts, ref_px)
            self._send_json({"success": True, "action": direction, "symbol": canon_sym, "dispatched_accounts": len(accts)})
            return

        if path == "/api/admin/accounts/test":
            existing = next((a for a in HUB.accounts if a.id == body.get("id")), None) if body.get("id") else None
            client = _build_account_from_payload(body, existing=existing)

            if client.broker_type == "DELTA":
                if not client.api_key or not client.api_secret:
                    if client.mode == "PAPER":
                        self._send_json({"success": True, "wallet_balance_usd": 100.0, "free_margin_usd": 100.0, "message": "PAPER mode verified"})
                    else:
                        self._send_json({"success": False, "error": "Enter both API Key and API Secret for LIVE mode"})
                    return
                res = client.request("GET", "/v2/wallet/balances", tag="TEST_CONN")
                if not res.get("success"):
                    self._send_json({"success": False, "error": res.get("error", "Delta authentication failed")})
                    return
                bal, avail = client.fetch_balance(force=True)
                self._send_json({"success": True, "wallet_balance_usd": bal, "free_margin_usd": avail})
                return

            if client.broker_type in ("PICKMYTRADE", "WEBHOOK"):
                pcfg = client.get_pair_cfg("XAUTUSD")
                ref_px = HUB.markets["XAUTUSD"].last_price or 4120.0
                sample_sl = 9.0 if client.sizing_mode == "MAX_RISK_USD" else 5.0
                test_lots, _, _ = ENGINE.compute_account_lots(client, "XAUTUSD", ref_px, sample_sl)
                if float(test_lots) <= 0:
                    eff_sl_t = client.get_effective_sl_pts("XAUTUSD", sample_sl, ref_px)
                    one_rk = round(eff_sl_t * float(pcfg.get("point_value", 10.0)), 2)
                    self._send_json({
                        "success": False,
                        "error": f"At {eff_sl_t:.2f} pts SL, 1 lot of {pcfg['symbol']} risks ${one_rk:.2f}, which exceeds your Max Risk (${client.risk_usd:.2f}). Increase Max Risk or reduce SL/Buffer.",
                    })
                    return
                if client.broker_type == "PICKMYTRADE":
                    sample = client.build_pickmytrade_payload("OPEN", "XAUTUSD", "LONG", test_lots, ref_px, sample_sl, 18.0, "TEST")
                else:
                    sample = client.build_generic_webhook_payload("OPEN", "XAUTUSD", "LONG", test_lots, ref_px, sample_sl, 18.0, -sample_sl, "TEST")
                if not client.webhook_url:
                    self._send_json({"success": False, "error": "Enter a valid Webhook URL first", "sample_payload": sample})
                    return
                if not bool(body.get("send_ping", False)):
                    eff_sl_t = client.get_effective_sl_pts("XAUTUSD", sample_sl, ref_px)
                    tot_rk = round(float(test_lots) * eff_sl_t * float(pcfg.get("point_value", 10.0)), 2)
                    rk_note = f" [Max Risk ${client.risk_usd:.0f} → {fmt_qty_json(test_lots)}x {pcfg['symbol']} = ${tot_rk:.0f} SL @ {eff_sl_t:.1f}pts]" if client.sizing_mode == "MAX_RISK_USD" else ""
                    self._send_json({
                        "success": True,
                        "preview_only": True,
                        "message": f"Payload validated for {client.broker_type} ({pcfg['symbol']} x {fmt_qty_json(test_lots)}){rk_note}. Enable 'Send Live Ping' to fire HTTP POST.",
                        "sample_payload": sample,
                    })
                    return
                ping_payload = sample if client.broker_type == "WEBHOOK" else {**sample, "test_ping": True}
                res = client.post_webhook_json(client.webhook_url, ping_payload, secret=client.webhook_secret)
                HUB.record_dispatch_log(
                    client, "TEST_PING", pcfg["symbol"], float(test_lots),
                    bool(res.get("success")), int(res.get("http_code", 0)),
                    res.get("error") or res.get("response") or "Webhook Ping",
                )
                self._send_json({
                    "success": bool(res.get("success")),
                    "http_code": res.get("http_code", 0),
                    "response": res.get("response", ""),
                    "error": res.get("error", ""),
                    "sample_payload": ping_payload,
                })
                return

            if client.broker_type == "TRADOVATE_API":
                res = client.test_tradovate_connection()
                self._send_json(res)
                return

            if client.broker_type == "MT5_API":
                if client.mt5_api_url:
                    pcfg = client.get_pair_cfg("XAUTUSD")
                    ping = client.build_mt5_command("PING", "XAUTUSD", "LONG", pcfg["lots"], 5.0, 15.0, reason="TEST")
                    res = client.post_webhook_json(client.mt5_api_url, ping, secret=client.bridge_token)
                    self._send_json({
                        "success": bool(res.get("success")),
                        "http_code": res.get("http_code", 0),
                        "response": res.get("response", ""),
                        "error": res.get("error", ""),
                        "bridge_token": client.bridge_token,
                    })
                    return
                self._send_json({
                    "success": True,
                    "bridge_token": client.bridge_token,
                    "bridge_online": (time.time() - client.last_bridge_heartbeat_ts) < 30.0 if client.last_bridge_heartbeat_ts > 0 else False,
                    "message": f"MT5 Bridge Token ready ({client.bridge_token[:8]}...). Connect SyndicateBridgeEA.mq5 to /api/bridge/poll.",
                })
                return

            self._send_json({"success": True})
            return

        if path in ("/api/admin/accounts/add", "/api/admin/accounts/update"):
            with HUB.lock:
                acct_id = str(body.get("id") or f"acct_{int(time.time()*1000)}")
                existing = next((a for a in HUB.accounts if a.id == acct_id), None)
                req_btype = str(body.get("broker_type") or (existing.broker_type if existing else "DELTA")).upper()
                if req_btype != "DELTA":
                    body["is_default"] = False
                elif body.get("is_default"):
                    for a in HUB.accounts:
                        a.is_default = False
                body["id"] = acct_id
                if existing:
                    if not bool(body.get("balance_edited", False)):
                        body.pop("wallet_balance_usd", None)
                        body.pop("free_margin_usd", None)
                updated_client = _build_account_from_payload(body, existing=existing)
                if updated_client.broker_type == "DELTA":
                    updated_client.fetch_balance(force=True)
                    if updated_client.is_live_authenticated:
                        for sym_l in updated_client.enabled_pairs:
                            HUB.executor.submit(updated_client.ensure_leverage, sym_l, True)
                if existing:
                    if existing.broker_type == "DELTA" and updated_client.broker_type != "DELTA":
                        other_deltas = [a for a in HUB.accounts if a.id != acct_id and a.broker_type == "DELTA"]
                        if not other_deltas:
                            self._send_json(
                                {"success": False, "error": "At least one DELTA account must remain to anchor the Default Public Dashboard."},
                                code=400,
                            )
                            return
                    idx = HUB.accounts.index(existing)
                    HUB.accounts[idx] = updated_client
                else:
                    HUB.accounts.append(updated_client)
                HUB.enforce_delta_default()
                HUB.save_runtime_config()
            self._send_json({"success": True, "account": updated_client.to_public_dict()})
            return

        if path == "/api/admin/accounts/delete":
            del_id = str(body.get("id", ""))
            with HUB.lock:
                if len(HUB.accounts) <= 1:
                    self._send_json({"success": False, "error": "Cannot delete the only configured account"}, code=400)
                    return
                target_del = next((a for a in HUB.accounts if a.id == del_id), None)
                if target_del and target_del.broker_type == "DELTA":
                    rem_deltas = [a for a in HUB.accounts if a.id != del_id and a.broker_type == "DELTA"]
                    if not rem_deltas:
                        self._send_json(
                            {"success": False, "error": "Keep at least one DELTA account as the Default Public Account (you can set its Mode to PAUSED or PAPER)."},
                            code=400,
                        )
                        return
                HUB.accounts = [a for a in HUB.accounts if a.id != del_id]
                HUB.enforce_delta_default()
                HUB.save_runtime_config()
            self._send_json({"success": True})
            return

        if path == "/api/admin/accounts/set_leverage":
            acct_id = str(body.get("id", "")).strip()
            try:
                new_lev = max(1, min(200, int(round(float(body.get("leverage", 50))))))
            except Exception:
                self._send_json({"success": False, "error": "Invalid leverage value"}, code=400)
                return
            target_acct = None
            with HUB.lock:
                target_acct = next((a for a in HUB.accounts if a.id == acct_id), None)
                if not target_acct:
                    self._send_json({"success": False, "error": "Account not found"}, code=404)
                    return
                target_acct.leverage = new_lev
                if isinstance(body.get("pair_leverages"), dict):
                    for sym_k, plev_v in body["pair_leverages"].items():
                        if sym_k in target_acct.pair_configs:
                            target_acct.pair_configs[sym_k]["leverage"] = max(0, min(200, int(plev_v or 0)))
                HUB.save_runtime_config()
            if target_acct.broker_type == "DELTA" and target_acct.is_live_authenticated:
                for sym_l in target_acct.enabled_pairs:
                    HUB.executor.submit(target_acct.ensure_leverage, sym_l, True)
            self._send_json({"success": True, "account": target_acct.to_public_dict()})
            return

        if path == "/api/admin/accounts/apply_risk_all":
            amt = float(body.get("risk_usd", 0))
            if amt <= 0:
                self._send_json({"success": False, "error": "Risk amount must be positive"}, code=400)
                return
            with HUB.lock:
                for a in HUB.accounts:
                    if a.sizing_mode in ("RISK_USD", "MAX_RISK_USD"):
                        a.risk_usd = amt
                HUB.save_runtime_config()
            self._send_json({"success": True})
            return

        if path == "/api/admin/positions/close":
            acct_id = str(body.get("account_id", ""))
            sym = str(body.get("symbol", "")).upper()
            with HUB.lock:
                pos = HUB.open_positions.get((acct_id, sym))
                acct = next((a for a in HUB.accounts if a.id == acct_id), None)
            if not pos or not acct:
                self._send_json({"success": False, "error": "Active position not found"}, code=404)
                return
            px = HUB.markets[sym].last_price or pos["entry_price"]
            ENGINE.close_position(acct, pos, round(px, 2), "ADMIN_FORCE_CLOSE")
            self._send_json({"success": True})
            return

        if path == "/api/admin/telegram":
            with HUB.lock:
                if body.get("bot_token"):
                    tok_clean = str(body["bot_token"]).strip()
                    if tok_clean.lower().startswith("bot") and ":" in tok_clean:
                        tok_clean = tok_clean[3:].strip()
                    HUB.telegram["bot_token"] = tok_clean
                if "chat_id" in body:
                    HUB.telegram["chat_id"] = str(body.get("chat_id", "")).strip()
                if "daily_summary_ist" in body:
                    HUB.telegram["daily_summary_ist"] = str(body.get("daily_summary_ist", "23:55")).strip()
                if "alert_scope" in body and str(body["alert_scope"]).upper() in ("DEFAULT_ONLY", "LIVE_ONLY"):
                    HUB.telegram["alert_scope"] = str(body["alert_scope"]).upper()
                for k in ("alert_open", "alert_partial", "alert_close", "alert_daily", "alert_error"):
                    if k in body:
                        HUB.telegram[k] = bool(body[k])
                HUB.save_runtime_config()
                masked = mask_secret(HUB.telegram.get("bot_token", ""), "tg_")
            self._send_json({"success": True, "bot_token_masked": masked})
            return

        if path == "/api/admin/telegram/test":
            with HUB.lock:
                changed = False
                if body.get("bot_token"):
                    tok_clean = str(body["bot_token"]).strip()
                    if tok_clean.lower().startswith("bot") and ":" in tok_clean:
                        tok_clean = tok_clean[3:].strip()
                    HUB.telegram["bot_token"] = tok_clean
                    changed = True
                if body.get("chat_id"):
                    HUB.telegram["chat_id"] = str(body["chat_id"]).strip()
                    changed = True
                if body.get("daily_summary_ist"):
                    HUB.telegram["daily_summary_ist"] = str(body["daily_summary_ist"]).strip()
                    changed = True
                if body.get("alert_scope") and str(body["alert_scope"]).upper() in ("DEFAULT_ONLY", "LIVE_ONLY"):
                    HUB.telegram["alert_scope"] = str(body["alert_scope"]).upper()
                    changed = True
                for k in ("alert_open", "alert_partial", "alert_close", "alert_daily", "alert_error"):
                    if k in body:
                        HUB.telegram[k] = bool(body[k])
                        changed = True
                if changed:
                    HUB.save_runtime_config()
                masked = mask_secret(HUB.telegram.get("bot_token", ""), "tg_")
                def_acct = HUB.get_default_account()
                acct_lbl = def_acct.label if def_acct else "Primary Delta Account"
                acct_mode = def_acct.mode if def_acct else "PAPER"
                acct_lev = f"{def_acct.leverage}x Cross" if def_acct else "100x Cross"
                acct_rk = f"${def_acct.risk_usd:,.2f}" if (def_acct and def_acct.sizing_mode == "RISK_USD") else "Fixed Lots"
            j_url = ENV_CFG["PUBLIC_JOURNAL_URL"]
            ok, msg = HUB.send_telegram(
                f"🧠 <b>AGENTIC BRAIN • DELTA CONNECTION VERIFIED</b>\n\n"
                f"🟢 <b>TELEGRAM ALERTS ACTIVE (PORT 5061)</b>\n"
                f"{TG_DIVIDER}\n"
                f"📌 <b>Account:</b> <code>{acct_lbl} ({acct_mode})</code>\n"
                f"🎯 <b>Assets:</b> <code>XAUTUSD • BTCUSD • ETHUSD</code>\n"
                f"⚡ <b>Leverage:</b> <code>{acct_lev}</code>\n"
                f"🛡️ <b>Strict Risk:</b> <code>{acct_rk}</code>\n"
                f"🕒 <b>Time:</b> <code>{fmt_ist_datetime_sec()}</code>\n"
                f"{TG_DIVIDER}\n"
                f"🔗 <a href=\"{j_url}\">Open Live Trading Journal</a>",
                kind="test",
            )
            self._send_json({"success": ok, "error": None if ok else msg, "bot_token_masked": masked})
            return

        self._send_json({"success": False, "error": "Unknown endpoint"}, code=404)


def start_http_server():
    server = ThreadingHTTPServer(("0.0.0.0", ENV_CFG["PORT"]), UnifiedJournalHTTPHandler)
    print(f"[MULTI-BROKER 3-ASSET DAEMON] Live Journal active at http://0.0.0.0:{ENV_CFG['PORT']}/")
    print(f"[MULTI-BROKER 3-ASSET DAEMON] Agents Architecture at http://0.0.0.0:{ENV_CFG['PORT']}/agents")
    server.serve_forever()


if __name__ == "__main__":
    t_srv = threading.Thread(target=start_http_server, daemon=True)
    t_srv.start()

    t_l2 = threading.Thread(target=stream_3asset_l2_every_second, daemon=True)
    t_l2.start()

    t_owen = threading.Thread(target=stream_owen_macro_loop, daemon=True)
    t_owen.start()

    print("=" * 78)
    print(f"  🏛️ TRADING TEAMS — MULTI-BROKER 3-ASSET LIVE ENGINE (PORT {ENV_CFG['PORT']})")
    print("  Strategy: PORT 5061 CYCLE-8 ALPHA HYBRID (ETH V4 · GOLD V3 · BTC V4 + Co-Exec V3_L2)")
    print("  Delta SL: 100% Identical Shared Preset SL, Preset TP1, Preset TP2 & Closed-1m Trail")
    print("  Anti-OT : Discrete 15m/30m/1h/4h PA Closes + Closed-1m-Only Lifecycle + Disk Cooldowns")
    print("  Streams : Multi-TF HTF Primer (15m..1D) + 24,000-Bar 1m RAM + 1s Live L2 Orderbook")
    print("  Isolate : All other VPS ports remain 100% untouched")
    print("=" * 78)
    while True:
        time.sleep(1.0)
