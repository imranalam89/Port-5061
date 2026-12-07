import numpy as np
import pandas as pd


def build_upgraded_30m_signals(df_htf: pd.DataFrame, df_act: pd.DataFrame, M: dict, H: dict) -> list[dict]:
    """Builds 30m Institutional Real-L2 Wave Signals (`17:ATLAS` Engulfing + `30m` Liquidity Sweep + `30m` Trend Pullback)."""
    c, ema200 = M["c"], M["ema200"]
    agg_spec = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}
    m30 = df_act[["open", "high", "low", "close", "volume"]].resample("30min", closed="left", label="right").agg(agg_spec).dropna()
    o30, h30, l30, c30 = (m30[k].to_numpy(dtype=np.float64) for k in ("open", "high", "low", "close"))
    ema10_30 = pd.Series(c30).ewm(span=10, adjust=False).mean().to_numpy(dtype=np.float64)
    ema20_30 = pd.Series(c30).ewm(span=20, adjust=False).mean().to_numpy(dtype=np.float64)
    ema50_30 = pd.Series(c30).ewm(span=50, adjust=False).mean().to_numpy(dtype=np.float64)
    tr30 = np.maximum(h30 - l30, np.maximum(np.abs(h30 - np.roll(c30, 1)), np.abs(l30 - np.roll(c30, 1))))
    tr30[0] = h30[0] - l30[0]
    atr30 = pd.Series(tr30).rolling(14, min_periods=1).mean().to_numpy(dtype=np.float64)
    box5_h = pd.Series(h30).shift(1).rolling(5, min_periods=2).max().bfill().to_numpy(dtype=np.float64)
    box5_l = pd.Series(l30).shift(1).rolling(5, min_periods=2).min().bfill().to_numpy(dtype=np.float64)
    sw3_h = pd.Series(h30).shift(1).rolling(3, min_periods=2).max().bfill().to_numpy(dtype=np.float64)
    sw3_l = pd.Series(l30).shift(1).rolling(3, min_periods=2).min().bfill().to_numpy(dtype=np.float64)

    idx_1m = df_act.index
    oct8_idx = M["oct8_idx"]
    utc_hr, mins, dow = M["utc_hr"], M["mins"], M["dow"]
    est_hr = ((utc_hr - 5) % 24).astype(np.int32)
    ist_min = ((utc_hr * 60 + mins + 330) % 1440).astype(np.int32)
    m30_map = H["m30_idx_map"]

    out30 = []
    for i in np.where(H["is_m30_close"] & (np.arange(len(idx_1m)) >= oct8_idx))[0]:
        hm_utc = int(utc_hr[i]) * 60 + int(mins[i])
        if dow[i] == 5 or (dow[i] == 6 and hm_utc < 22 * 60 + 30) or (dow[i] == 4 and hm_utc >= 19 * 60 + 30):
            continue
        if (20 * 60 + 45) <= hm_utc <= (22 * 60 + 15) or M["news_lock"][i] or M["spread"][i] > 0.58:
            continue
        if M["chop"][i] > 55.5:
            continue
        ist_m = int(ist_min[i])
        if not ((270 <= ist_m <= 630) or (720 <= ist_m <= 1410)):
            continue
        k30 = int(m30_map[i])
        if k30 < 6:
            continue

        bo, bh, bl, bc = float(o30[k30]), float(h30[k30]), float(l30[k30]), float(c30[k30])
        po, ph, pl, pc = float(o30[k30 - 1]), float(h30[k30 - 1]), float(l30[k30 - 1]), float(c30[k30 - 1])
        rng30 = max(bh - bl, 0.10)
        body30 = abs(bc - bo)
        prev_body30 = abs(pc - po)
        a30 = max(float(atr30[k30]), 5.0)
        e10, e20, e50 = float(ema10_30[k30]), float(ema20_30[k30]), float(ema50_30[k30])
        lw30, uw30 = min(bo, bc) - bl, bh - max(bo, bc)
        sess_tag = "ASIA" if int(utc_hr[i]) < 7 else ("LONDON" if 2 <= est_hr[i] <= 7 else "NEW_YORK")

        lr = float(M["l2_ratio"][i])
        dv5, dv15 = float(M["d5"][i]), float(M["d15"][i])
        bp240 = float(M["bpos240"][i])

        # 1) 17:ATLAS 30m Base-Launch Engulfing
        near_base = abs(bo - e20) <= 0.95 * a30
        bull_eng = (
            near_base and (bc > bo) and (bc > ph) and (body30 / rng30 >= 0.50)
            and (0.35 * a30 <= rng30 <= 1.70 * a30) and ((bh - bc) / rng30 <= 0.28) and (bc >= e20)
            and (((pc <= po) and (body30 >= 1.00 * max(prev_body30, 0.35))) or (bc > float(box5_h[k30])))
        )
        bear_eng = (
            near_base and (bc < bo) and (bc < pl) and (body30 / rng30 >= 0.50)
            and (0.35 * a30 <= rng30 <= 1.70 * a30) and ((bc - bl) / rng30 <= 0.28) and (bc <= e20)
            and (((pc >= po) and (body30 >= 1.00 * max(prev_body30, 0.35))) or (bc < float(box5_l[k30])))
        )
        trend_l = H["active_d_hammer_bull"][i] or (e20 >= e50 and c[i] >= ema200[i] and not H["active_d_star_bear"][i])
        trend_s = H["active_d_star_bear"][i] or (e20 <= e50 and c[i] <= ema200[i] and not H["active_d_hammer_bull"][i])

        if bull_eng and trend_l and lr >= 1.02 and (dv5 > 0 or dv15 > 0):
            raw_sl = max(4.50, min(14.0, (bc - min(bl, pl)) + 0.55))
            sl_d = round(max(3.60, min(8.20, raw_sl * 0.68)), 2)
            if (float(H["next_htf_res"][i]) - bc) >= max(2.2 * sl_d, 13.0):
                out30.append({
                    "idx": int(i), "direction": "LONG", "tf": "30m",
                    "strat_id": "30M_ATLAS_ENGULF_HTF", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_ENGULF_HTF",
                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, raw_sl * 0.85), 2), "vote_strength": 6,
                    "is_atlas": True, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_ATLAS_ENGULF_WAVE", "session_tag": sess_tag,
                })
                continue
        elif bear_eng and trend_s and lr <= 0.98 and (dv5 < 0 or dv15 < 0):
            raw_sl = max(4.50, min(14.0, (max(bh, ph) - bc) + 0.55))
            sl_d = round(max(3.60, min(8.20, raw_sl * 0.68)), 2)
            if (bc - float(H["next_htf_sup"][i])) >= max(2.2 * sl_d, 13.0):
                out30.append({
                    "idx": int(i), "direction": "SHORT", "tf": "30m",
                    "strat_id": "30M_ATLAS_ENGULF_HTF", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_ENGULF_HTF",
                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, raw_sl * 0.85), 2), "vote_strength": 6,
                    "is_atlas": True, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_ATLAS_ENGULF_WAVE", "session_tag": sess_tag,
                })
                continue

        # 2) 30m 3-Bar Swing Liquidity Sweep + Reclaim + Real L2 (`>=1.03` / `<=0.97`) + Orderflow
        s3l, s3h = float(sw3_l[k30]), float(sw3_h[k30])
        bull_sw30 = (
            (bl <= s3l - 0.25) and (bc > s3l + 0.10) and (bc >= o30[k30] - 0.10 * rng30)
            and ((lw30 / rng30 >= 0.35) or (bc > bo and body30 / rng30 >= 0.40))
            and (lr >= 1.03) and (dv5 > 0 or dv15 > 0) and (bp240 <= 0.58) and trend_l
        )
        bear_sw30 = (
            (bh >= s3h + 0.25) and (bc < s3h - 0.10) and (bc <= o30[k30] + 0.10 * rng30)
            and ((uw30 / rng30 >= 0.35) or (bc < bo and body30 / rng30 >= 0.40))
            and (lr <= 0.97) and (dv5 < 0 or dv15 < 0) and (bp240 >= 0.42) and trend_s
        )
        if bull_sw30:
            raw_sl = max(4.20, min(11.50, (bc - bl) + 0.55))
            sl_d = round(max(3.40, min(7.60, raw_sl * 0.65)), 2)
            if (float(H["next_htf_res"][i]) - bc) >= max(2.2 * sl_d, 12.0):
                out30.append({
                    "idx": int(i), "direction": "LONG", "tf": "30m",
                    "strat_id": "30M_SWEEP_RECLAIM_L2", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_SWEEP_L2",
                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, raw_sl * 0.85), 2), "vote_strength": 5,
                    "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_SWING_SWEEP_L2_RECLAIM", "session_tag": sess_tag,
                })
                continue
        elif bear_sw30:
            raw_sl = max(4.20, min(11.50, (bh - bc) + 0.55))
            sl_d = round(max(3.40, min(7.60, raw_sl * 0.65)), 2)
            if (bc - float(H["next_htf_sup"][i])) >= max(2.2 * sl_d, 12.0):
                out30.append({
                    "idx": int(i), "direction": "SHORT", "tf": "30m",
                    "strat_id": "30M_SWEEP_RECLAIM_L2", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_SWEEP_L2",
                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, raw_sl * 0.85), 2), "vote_strength": 5,
                    "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_SWING_SWEEP_L2_RECLAIM", "session_tag": sess_tag,
                })
                continue

        # 3) 30m EMA10/20 Value Pullback Continuation + Real L2 + Dual Orderflow
        bull_pb30 = (
            (e10 > e20) and (e20 > e50 + 1.0) and (c[i] > ema200[i]) and (M["adx"][i] >= 19.0)
            and (bl <= e10 + 0.15 * a30) and (bl >= e50 - 0.20 * a30) and (bc > e10) and (bc > bo) and (body30 / rng30 >= 0.38)
            and (lr >= 1.03) and (dv5 > 0) and (dv15 >= 0) and (bp240 <= 0.72) and not H["active_d_star_bear"][i]
        )
        bear_pb30 = (
            (e10 < e20) and (e20 < e50 - 1.0) and (c[i] < ema200[i]) and (M["adx"][i] >= 19.0)
            and (bh >= e10 - 0.15 * a30) and (bh <= e50 + 0.20 * a30) and (bc < e10) and (bc < bo) and (body30 / rng30 >= 0.38)
            and (lr <= 0.97) and (dv5 < 0) and (dv15 <= 0) and (bp240 >= 0.28) and not H["active_d_hammer_bull"][i]
        )
        if bull_pb30:
            raw_sl = max(4.00, min(11.00, (bc - bl) + 0.55))
            sl_d = round(max(3.40, min(7.40, raw_sl * 0.65)), 2)
            if (float(H["next_htf_res"][i]) - bc) >= max(2.2 * sl_d, 11.5):
                out30.append({
                    "idx": int(i), "direction": "LONG", "tf": "30m",
                    "strat_id": "30M_EMA_TREND_PB_L2", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_EMA_PB_L2",
                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, raw_sl * 0.85), 2), "vote_strength": 5,
                    "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_EMA10_20_PULLBACK_L2", "session_tag": sess_tag,
                })
        elif bear_pb30:
            raw_sl = max(4.00, min(11.00, (bh - bc) + 0.55))
            sl_d = round(max(3.40, min(7.40, raw_sl * 0.65)), 2)
            if (bc - float(H["next_htf_sup"][i])) >= max(2.2 * sl_d, 11.5):
                out30.append({
                    "idx": int(i), "direction": "SHORT", "tf": "30m",
                    "strat_id": "30M_EMA_TREND_PB_L2", "setup_agent": "17:ATLAS", "playbook": "ATLAS_30M_EMA_PB_L2",
                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, raw_sl * 0.85), 2), "vote_strength": 5,
                    "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None, "box_edge_swept": None,
                    "htf_reason": "30M_EMA10_20_PULLBACK_L2", "session_tag": sess_tag,
                })
    return out30


def filter_signals_by_24agent_l2_dom(
    sigs: list[dict], M: dict, OW: dict, dom_sweep_min: float = 0.78, l2_min_all: float = 0.96, owen_trend_veto: float = -0.85
) -> list[dict]:
    """Applies `11:SAM` L2 depth ratio, `24:DOMINIC` resting MBP-10 DOM walls, and `4:OWEN` macro trend-fade guards."""
    out = []
    for s in sigs:
        i = s["idx"]
        is_l = s["direction"] == "LONG"
        lr = float(M["l2_ratio"][i])
        fav_l2 = lr if is_l else (1.0 / max(lr, 0.15))
        dom_r = float(M["dom_wall_ratio"][i])
        fav_dom = dom_r if is_l else (1.0 / max(dom_r, 0.10))
        fav_ow = (1.0 if is_l else -1.0) * float(OW["owen_gold_score"][i])
        is_reg_trend = bool(M["regime_trending"][i])
        is_sweep = any(k in str(s["setup_agent"]) + str(s["playbook"]) for k in ("JUDAS", "SWEEP", "LIQ_BOX"))

        # 11:SAM Real L2 Depth Ratio Guard
        if fav_l2 < l2_min_all:
            continue
        # 24:DOMINIC Resting Top-10 MBP-10 DOM Wall Guard (do not fade a liquidity sweep into an opposing resting iceberg wall!)
        if bool(M["has_mbp10"][i]):
            if is_sweep and fav_dom < dom_sweep_min:
                continue
            if (not is_sweep) and fav_dom < 0.58:
                continue
        # 4:OWEN Macro Trend-Fade Guard (do not fade a 4H extreme inside a strong TRENDING regime against macro USD/Yield/Silver flow!)
        if is_reg_trend and is_sweep and fav_ow <= owen_trend_veto:
            continue
        out.append(s)
    return out


