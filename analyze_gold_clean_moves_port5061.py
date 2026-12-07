"""
PORT 5061 · Gold (XAUTUSD) Clean-Move ($15 / $20 / $30 / $40 / $60+) Forensics & Predictive Blueprint Builder
=============================================================================================================
100% Standalone Inside `Port 5061/` — ZERO Changes to GitHub, VPS, or `port 5059/`.

Builds:
  - `Port 5061/data/gold_clean_move_forensics_port5061.json`
  - `Port 5061/gold_CLEAN_MOVE_FORENSICS_PORT5061.html` (Full-Data Interactive Institutional UI)
"""
import json
import os
import shutil

WORKSPACE = r"C:\Users\USER\OneDrive\Desktop\Agents Team MT"
PORT_DIR = os.path.join(WORKSPACE, "Port 5061")
DATA_DIR = os.path.join(PORT_DIR, "data")
SCRATCH_DEEP = r"C:\Users\USER\.gemini\antigravity\brain\bb3cd516-edfe-4612-875d-c4011e0b4f5a\scratch\gold_precursor_deep_forensics.json"

OUT_JSON = os.path.join(DATA_DIR, "gold_clean_move_forensics_port5061.json")
OUT_HTML = os.path.join(PORT_DIR, "gold_CLEAN_MOVE_FORENSICS_PORT5061.html")


def build_clean_move_html(data: dict) -> str:
    # Keep full event lists for interactive explorer
    payload_str = json.dumps(data, separators=(",", ":"))
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>PORT 5061 · Gold (XAUTUSD) Clean-Move ($15 / $20 / $40+) Forensics &amp; Predictive Blueprint</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
  :root {{
    --bg:#060a13; --panel:#0d1424; --card:#111b30; --border:#1e2d4a;
    --text:#f1f5f9; --muted:#94a3b8; --dim:#64748b;
    --gold:#fbbf24; --green:#10b981; --lime:#4ade80; --cyan:#06b6d4;
    --blue:#38bdf8; --purple:#a855f7; --pink:#ec4899; --red:#fb7185;
    --mono:'JetBrains Mono',Consolas,monospace;
  }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; padding:22px; background:var(--bg); color:var(--text); font-family:Inter,system-ui,-apple-system,sans-serif; line-height:1.5; }}
  .wrap {{ max-width:1560px; margin:0 auto; }}
  .hdr {{ background:linear-gradient(135deg,#0d1527 0%,#16223d 100%); border:1px solid #2b3f66; border-radius:16px; padding:22px 26px; margin-bottom:20px; display:flex; justify-content:space-between; align-items:flex-start; gap:16px; flex-wrap:wrap; }}
  .badge {{ display:inline-block; padding:4px 10px; border-radius:999px; font-size:11px; font-weight:700; letter-spacing:0.4px; background:#172542; color:var(--gold); border:1px solid #3b5280; margin-right:6px; margin-bottom:6px; }}
  .badge-green {{ background:rgba(16,185,129,0.14); color:var(--lime); border-color:rgba(16,185,129,0.4); }}
  h1 {{ margin:4px 0 6px; font-size:23px; font-weight:800; letter-spacing:-0.3px; }}
  .sub {{ color:var(--muted); font-size:13px; max-width:980px; }}
  .nav-btns {{ display:flex; gap:8px; flex-wrap:wrap; margin-top:8px; }}
  .btn {{ display:inline-block; padding:7px 13px; border-radius:8px; font-size:12px; font-weight:700; color:#e2e8f0; background:#131f38; border:1px solid #2d436b; text-decoration:none; cursor:pointer; }}
  .btn:hover {{ border-color:var(--gold); color:var(--gold); }}
  .btn.active {{ background:rgba(251,191,36,0.16); border-color:var(--gold); color:var(--gold); }}
  .kpis {{ display:grid; grid-template-columns:repeat(6,1fr); gap:13px; margin-bottom:20px; }}
  .kpi {{ background:var(--panel); border:1px solid var(--border); border-radius:13px; padding:15px 16px; }}
  .kpi .lbl {{ font-size:10.5px; text-transform:uppercase; letter-spacing:0.5px; color:var(--muted); font-weight:700; }}
  .kpi .val {{ font-size:23px; font-weight:800; margin-top:5px; font-family:var(--mono); }}
  .kpi .hint {{ font-size:11.5px; color:var(--muted); margin-top:4px; }}
  .tabs {{ display:flex; gap:8px; flex-wrap:wrap; margin-bottom:18px; }}
  .tab-btn {{ background:#0f182b; color:#cbd5e1; border:1px solid #263859; padding:10px 16px; border-radius:10px; font-weight:700; font-size:12.5px; cursor:pointer; }}
  .tab-btn.active {{ background:var(--gold); color:#090d16; border-color:var(--gold); }}
  .tab-pane {{ display:none; }}
  .tab-pane.active {{ display:block; }}
  .card {{ background:var(--panel); border:1px solid var(--border); border-radius:14px; padding:20px; margin-bottom:18px; overflow-x:auto; }}
  h2 {{ font-size:16px; margin:0 0 12px; color:#f8fafc; display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; }}
  h3 {{ font-size:14px; margin:0 0 8px; color:var(--gold); }}
  .grid2 {{ display:grid; grid-template-columns:1fr 1fr; gap:18px; }}
  .grid3 {{ display:grid; grid-template-columns:repeat(3,1fr); gap:16px; }}
  .grid4 {{ display:grid; grid-template-columns:repeat(4,1fr); gap:14px; }}
  .law-box {{ background:var(--card); border:1px solid #243656; border-top:3px solid var(--gold); border-radius:12px; padding:16px; }}
  .law-box p {{ margin:6px 0 0; font-size:12.5px; color:var(--muted); line-height:1.55; }}
  table {{ width:100%; border-collapse:collapse; font-size:12.5px; }}
  th {{ text-align:left; padding:10px 8px; border-bottom:1px solid #2a3d61; color:var(--muted); font-size:11px; text-transform:uppercase; white-space:nowrap; }}
  td {{ padding:9px 8px; border-bottom:1px solid #18253d; vertical-align:middle; }}
  tr:hover td {{ background:rgba(56,189,248,0.05); }}
  .mono {{ font-family:var(--mono); }}
  .pill {{ display:inline-block; padding:2px 8px; border-radius:6px; font-size:11px; font-weight:700; }}
  .pill-l {{ background:rgba(74,222,128,0.16); color:#4ade80; }}
  .pill-s {{ background:rgba(251,113,133,0.16); color:#fb7185; }}
  .pill-gold {{ background:rgba(251,191,36,0.16); color:#fbbf24; }}
  .pill-cyan {{ background:rgba(6,182,212,0.16); color:#22d3ee; }}
  .ctrl {{ display:flex; gap:10px; align-items:center; flex-wrap:wrap; margin-bottom:14px; }}
  select, input {{ background:#080e1a; color:#f1f5f9; border:1px solid #2b3f66; border-radius:8px; padding:8px 12px; font-size:12.5px; }}
  @media (max-width:1150px) {{ .kpis {{ grid-template-columns:repeat(2,1fr); }} .grid2,.grid3,.grid4 {{ grid-template-columns:1fr; }} }}
</style>
</head>
<body>
<div class="wrap">
  <div class="hdr">
    <div>
      <div>
        <span class="badge">PORT 5061 · GOLD CLEAN-MOVE RESEARCH LAB</span>
        <span class="badge">74,273 L2+MACRO 1M BARS + 323,313 7.5-MO DELTA BARS</span>
        <span class="badge badge-green">GITHUB &amp; VPS 100% UNTOUCHED</span>
      </div>
      <h1>🥇 Gold (XAUTUSD) Clean-Move Forensics ($15 / $20 / $40+ Waves) &amp; Predictive Blueprint</h1>
      <div class="sub">
        Empirical anatomy of every clean low-drawdown Gold expansion across 5m, 10m, 30m, 60m, 120m &amp; 240m:
        Exact UTC &amp; IST Power Clocks &bull; Pre-Move Sideways Compression &amp; Stop-Sweep Laws &bull; Why Raw Breakouts Fail (29.8% WR) vs Swept-Edge Flag Launches (PF 2.44) &bull; Port 5061 P3 Gap Audit
      </div>
      <div class="nav-btns">
        <a class="btn active" href="gold_CLEAN_MOVE_FORENSICS_PORT5061.html">🔬 Gold Clean-Move Forensics</a>
        <a class="btn" href="backtest_UNIFIED_3ASSET_PORT5061_MASTER_REPORT.html">🏆 Unified 3-Asset Master</a>
        <a class="btn" href="backtest_GOLD_OCT8_PORT5061_INSTITUTIONAL_REPORT.html">🥇 Gold 7-Tab Backtest</a>
        <a class="btn" href="backtest_BTC_OCT8_PORT5061_INSTITUTIONAL_REPORT.html">🪙 BTC 7-Tab Backtest</a>
        <a class="btn" href="backtest_ETH_OCT8_PORT5061_INSTITUTIONAL_REPORT.html">🔷 ETH 7-Tab Backtest</a>
        <a class="btn" href="live_journal_multibroker.html">📊 Live Desk</a>
      </div>
    </div>
    <div style="text-align:right;">
      <div style="font-size:11px;color:var(--muted);">GOLD PRICE REGIME</div>
      <div class="mono" style="font-size:16px;font-weight:800;color:var(--gold);">$3,431.83 &rarr; $4,214.69</div>
      <div style="font-size:11.5px;color:var(--muted);margin-top:3px;">IS: Oct 8–Nov 1 &bull; Unseen OOS: Nov 2–Nov 28, 2026</div>
      <div style="font-size:11.5px;color:var(--cyan);margin-top:2px;">Cross-Validated: Apr 18–Nov 28 (897 $20+ Waves)</div>
    </div>
  </div>

  <div class="kpis">
    <div class="kpi">
      <div class="lbl">Clean $15+ in &le;10m</div>
      <div class="val" style="color:var(--lime);">200 Waves</div>
      <div class="hint">Avg +$20.9 in 6.9m (109L / 91S)</div>
    </div>
    <div class="kpi">
      <div class="lbl">Clean $20+ in &le;30m</div>
      <div class="val" style="color:var(--gold);">167 Waves</div>
      <div class="hint">Avg +$29.2 in 18.6m &bull; 897 in 7.5 Mo</div>
    </div>
    <div class="kpi">
      <div class="lbl">Clean $40+ in &le;120m</div>
      <div class="val" style="color:var(--cyan);">46 Waves</div>
      <div class="hint">Avg +$52.7 in 79.7m (21 $60+/4h)</div>
    </div>
    <div class="kpi">
      <div class="lbl">#1 Power Clocks (IST / UTC)</div>
      <div class="val" style="color:var(--blue);font-size:18px;">06:30 &amp; 18:30 IST</div>
      <div class="hint">01:00 UTC (23.8%) &amp; 13:00 UTC (25.7%)</div>
    </div>
    <div class="kpi">
      <div class="lbl">Pre-Move Sideways Coil</div>
      <div class="val" style="color:var(--purple);">87.4%–93.5%</div>
      <div class="hint">60m Overlap ER&lt;0.18 + 73.9% Sweep First</div>
    </div>
    <div class="kpi">
      <div class="lbl">Top Causal Predictor (OOS)</div>
      <div class="val" style="color:var(--lime);">PF 2.44</div>
      <div class="hint">4H Impulse &rarr; 60m Flag Pause (+$129.32)</div>
    </div>
  </div>

  <div class="tabs">
    <button class="tab-btn active" onclick="openTab('t-overview', this)">1. Multi-Horizon Summary &amp; 5 Pre-Move Laws</button>
    <button class="tab-btn" onclick="openTab('t-clock', this)">2. Exact Time-of-Day (IST &amp; UTC) &amp; 7.5-Month Clock</button>
    <button class="tab-btn" onclick="openTab('t-predictors', this)">3. Causal Predictors &amp; Port 5061 P3 Gap Audit</button>
    <button class="tab-btn" onclick="openTab('t-catalog', this)">4. Full Clean-Move Event Explorer (All Waves)</button>
  </div>

  <!-- TAB 1 -->
  <div id="t-overview" class="tab-pane active">
    <div class="card">
      <h2>📊 Complete Multi-Horizon Clean Gold Move Matrix (Oct 8 – Nov 28, 2026 · 52 Active Days)</h2>
      <table>
        <thead>
          <tr>
            <th>Clean Move Tier</th>
            <th style="text-align:right;">Window</th>
            <th style="text-align:right;">Min Move</th>
            <th style="text-align:right;">Max MAE Allowed</th>
            <th style="text-align:right;">Distinct Waves</th>
            <th style="text-align:right;">Long / Short</th>
            <th style="text-align:right;">Avg Peak Move</th>
            <th style="text-align:right;">Avg Mins to Hit</th>
            <th style="text-align:right;">Start Pos in 60m Box</th>
            <th style="text-align:right;">Swept 30m H/L First</th>
            <th>Top Peak Hours (UTC / IST)</th>
          </tr>
        </thead>
        <tbody id="horizonBody"></tbody>
      </table>
    </div>

    <div class="grid4" style="margin-bottom:18px;">
      <div class="law-box" style="border-top-color:#10b981;">
        <h3>Law 1 · 87%–93.5% Start From a Sideways Coil</h3>
        <p>Before <b>87.4%</b> of $20+/30m waves and <b>93.5%</b> of $40+/2h waves, Gold spent the prior 60 minutes in a <b>sideways overlapping range</b> (Efficiency Ratio &lt; 0.18, avg 60m width $16.80 for $40+ waves). Dead low-ATR regimes (&lt;$1.30/m) rarely expand (1.58%), whereas <b>Sideways Coils inside Active Volatility (ATR60 &ge; $1.50)</b> multiply clean-move probability by <b>6.0x</b>!</p>
      </div>
      <div class="law-box" style="border-top-color:#fbbf24;">
        <h3>Law 2 · The Breakout Paradox (Starts at 6.6%–17.3% of Box!)</h3>
        <p>Chasing raw 1m/5m breakouts above the sideways box <b>LOSES (29.8% WR, PF 0.66)</b>! Why? Because true clean waves actually begin <b>INSIDE the opposite/swept edge of the 60m box</b>: median start position is <b>17.3%</b> for $20+/30m moves and <b>6.6%</b> for $40+/2h moves — and <b>73.9% of $40+ waves sweep the prior 30m High/Low FIRST</b> before reversing!</p>
      </div>
      <div class="law-box" style="border-top-color:#38bdf8;">
        <h3>Law 3 · Two Institutional Power Clocks Rule Gold</h3>
        <p>Over <b>52% of all $40+ 2-hour waves</b> and <b>63% of $20+/30m waves</b> ignite in two tight daily windows:<br>
        1) <b>Asia / Shanghai SGE Open:</b> <code>05:30–08:00 IST</code> (<code>00:00–02:30 UTC</code>, peaking at <code>06:30 IST / 01:00 UTC</code> = 23.8% hit rate!)<br>
        2) <b>Pre-COMEX / US 8:30 ET / NYSE:</b> <code>17:30–21:00 IST</code> (<code>12:00–15:30 UTC</code>, peaking at <code>18:30 IST / 13:00 UTC</code> = 25.7%!).<br>
        Meanwhile <code>14:30 IST (09:00 UTC)</code> &amp; <code>11:30 IST (06:00 UTC)</code> had <b>0.00%</b> $20/30m waves!</p>
      </div>
      <div class="law-box" style="border-top-color:#ec4899;">
        <h3>Law 4 · Wed–Fri Dominance &amp; 4H Flag Leg-2 (PF 2.44)</h3>
        <p><b>Wednesday, Thursday, and Friday</b> generate <b>72%</b> of fast $15+/10m bursts (73% more probable per bar than Mon–Tue). For predicting $20–$40+ runners causally, <b>4H Impulse (&ge;$18) &rarr; 60m Sideways Flag Pause &rarr; Pullback Turn + 4:OWEN</b> achieved <b>50.0% WR, PF 2.44, +$129.32</b> (positive in both IS &amp; Unseen OOS!).</p>
      </div>
    </div>

    <div class="grid2">
      <div class="card">
        <h2>Pre-Move Market Regime &amp; Precursor Probability Lift (Across 10,320 5m Closes)</h2>
        <table>
          <thead>
            <tr>
              <th>Pre-Move Condition (Known Causally at Bar Close)</th>
              <th style="text-align:right;">5m Bars</th>
              <th style="text-align:right;">Clean $15/30m</th>
              <th style="text-align:right;">Clean $20/30m</th>
              <th style="text-align:right;">$20 Lift</th>
              <th style="text-align:right;">Clean $35/2h</th>
            </tr>
          </thead>
          <tbody id="liftCondBody"></tbody>
        </table>
      </div>
      <div class="card">
        <h2>Pre-Move Structural Archetypes ($20+/30m vs $40+/120m Waves)</h2>
        <canvas id="archChart" height="190"></canvas>
      </div>
    </div>
  </div>

  <!-- TAB 2 -->
  <div id="t-clock" class="tab-pane">
    <div class="grid2">
      <div class="card">
        <h2>⏰ Hourly Probability of Clean $15/30m, $20/30m &amp; $35/2h Move (UTC &amp; IST)</h2>
        <canvas id="hrProbChart" height="210"></canvas>
      </div>
      <div class="card">
        <h2>📅 7.5-Month Pure Delta Validation (Apr 18 – Nov 28, 2026 · 897 Clean $20+ Waves)</h2>
        <canvas id="hr7mChart" height="210"></canvas>
      </div>
    </div>
    <div class="card">
      <h2>Complete 24-Hour Gold Clean-Move Clock Table (Exact UTC &amp; IST Trading Schedule)</h2>
      <table>
        <thead>
          <tr>
            <th>UTC Hour</th>
            <th>IST Window (+05:30)</th>
            <th>Institutional Session Catalyst</th>
            <th style="text-align:right;">Clean $15 / 30m Prob</th>
            <th style="text-align:right;">Lift vs Avg</th>
            <th style="text-align:right;">Clean $20 / 30m Prob</th>
            <th style="text-align:right;">Clean $35 / 2h Prob</th>
            <th style="text-align:right;">7.5-Mo $20+ Count</th>
            <th>Actionable Verdict</th>
          </tr>
        </thead>
        <tbody id="clockTableBody"></tbody>
      </table>
    </div>
  </div>

  <!-- TAB 3 -->
  <div id="t-predictors" class="tab-pane">
    <div class="grid2">
      <div class="card">
        <h2>🎯 Port 5061 Gold P3 Gap Audit — How Much of Clean Waves Does Current P3 Catch?</h2>
        <p style="font-size:12.5px;color:var(--muted);margin-top:0;">
          Current Port 5061 Gold P3 (<code>165T, WR 70.91%, PF 2.57, +$360.97</code>) is super selective and catches <b>67.5%</b> of fast 30m waves when in-trade,
          <b>but misses ~74%–81% of standalone waves</b> AND captures only <b>32.0% of $40+/2h waves</b> and <b>23.4% of $60+/4h waves</b> because early stall/adaptive locks exit during mid-trend sideways flags!
        </p>
        <table>
          <thead>
            <tr>
              <th>Forward Clean Wave Tier (When P3 Entered)</th>
              <th style="text-align:right;">P3 Trades</th>
              <th style="text-align:right;">Avg Wave Potential</th>
              <th style="text-align:right;">Avg P3 Captured</th>
              <th style="text-align:right;">Capture %</th>
              <th style="text-align:right;">Left on Table</th>
            </tr>
          </thead>
          <tbody>
            <tr><td><b>$15+ Clean Move in &le;30m</b></td><td class="mono" style="text-align:right;">21</td><td class="mono" style="text-align:right;color:var(--gold);">+$25.50</td><td class="mono" style="text-align:right;color:var(--lime);">+$16.10</td><td class="mono" style="text-align:right;">63.2%</td><td class="mono" style="text-align:right;color:var(--muted);">$9.40/T</td></tr>
            <tr><td><b>$20+ Clean Move in &le;30m</b></td><td class="mono" style="text-align:right;">10</td><td class="mono" style="text-align:right;color:var(--gold);">+$34.20</td><td class="mono" style="text-align:right;color:var(--lime);">+$23.10</td><td class="mono" style="text-align:right;">67.5%</td><td class="mono" style="text-align:right;color:var(--muted);">$11.10/T</td></tr>
            <tr><td><b>$25+ Clean Move in &le;60m</b></td><td class="mono" style="text-align:right;">15</td><td class="mono" style="text-align:right;color:var(--gold);">+$40.20</td><td class="mono" style="text-align:right;color:var(--lime);">+$19.20</td><td class="mono" style="text-align:right;">47.8%</td><td class="mono" style="text-align:right;color:var(--red);">$21.00/T</td></tr>
            <tr><td><b>$40+ Clean Move in &le;120m</b></td><td class="mono" style="text-align:right;">12</td><td class="mono" style="text-align:right;color:var(--gold);">+$48.70</td><td class="mono" style="text-align:right;color:var(--lime);">+$15.60</td><td class="mono" style="text-align:right;color:var(--red);"><b>32.0%</b></td><td class="mono" style="text-align:right;color:var(--red);"><b>$33.10/T</b></td></tr>
            <tr><td><b>$60+ Clean Move in &le;240m</b></td><td class="mono" style="text-align:right;">9</td><td class="mono" style="text-align:right;color:var(--gold);">+$77.20</td><td class="mono" style="text-align:right;color:var(--lime);">+$18.10</td><td class="mono" style="text-align:right;color:var(--red);"><b>23.4%</b></td><td class="mono" style="text-align:right;color:var(--red);"><b>$59.10/T</b></td></tr>
          </tbody>
        </table>
      </div>

      <div class="card">
        <h2>🚀 Strictly Causal Predictive Triggers Tested (Zero Lookahead · $5 Risk · 0.01% Fee)</h2>
        <p style="font-size:12.5px;color:var(--muted);margin-top:0;">
          Notice the stark contrast: <b>Rule #4 (chasing fast breakout candles)</b> loses (<code>-$62.01</code>), whereas <b>Rule #3 (4H Impulse &rarr; 60m Sideways Flag &rarr; Pullback Turn)</b> and <b>Rule #2 (Daily Hammer/Star + Prime Clock + Swept Box Edge)</b> profit in BOTH In-Sample and Unseen OOS!
        </p>
        <table>
          <thead>
            <tr>
              <th>Causal Predictive Rule</th>
              <th>Target</th>
              <th style="text-align:right;">Trades</th>
              <th style="text-align:right;">WR</th>
              <th style="text-align:right;">PF</th>
              <th style="text-align:right;">IS Net</th>
              <th style="text-align:right;">Unseen OOS</th>
              <th style="text-align:right;">Total Net</th>
            </tr>
          </thead>
          <tbody id="predRulesBody"></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <h2>🧠 Actionable Blueprint for Port 5061 Next Backtest Upgrade (Gold Clean-Wave Sniper + Power-Clock Runner)</h2>
      <div class="grid3">
        <div class="law-box" style="border-top-color:#4ade80;">
          <h3>Upgrade 1 · 4H Impulse &rarr; 60m Sideways Flag Sniper</h3>
          <p>When Gold has already displaced <b>&ge;$18 over 4H</b> (strong institutional trend day) and pauses in a <b>60m sideways overlapping flag (ER60 &le; 0.25)</b> with aligned <code>4:OWEN</code> macro: enter on the 5m pullback turn in the lower/upper 45% of the flag (SL $5.50–$6.00, BE at +$11.50, target +$35 / 2H structure).</p>
        </div>
        <div class="law-box" style="border-top-color:#fbbf24;">
          <h3>Upgrade 2 · Power-Clock Trail Relaxation (05:30–07:30 &amp; 17:30–20:30 IST)</h3>
          <p>When a Gold trade is open entering <code>00:00–02:00 UTC</code> (Shanghai Open) or <code>12:00–15:00 UTC</code> (Pre-COMEX / US Open) with aligned <code>4:OWEN</code> + Daily Hammer/Star bias: widen mid-wave Chandelier/Stall locks once BE (+$1.20) is secured so $40–$77 2H/4H waves aren't cut at +$15!</p>
        </div>
        <div class="law-box" style="border-top-color:#38bdf8;">
          <h3>Upgrade 3 · Dead-Zone &amp; Low-ATR Breakout Shield</h3>
          <p>Block expansion/breakout chasing during verified 0%–3% dead hours (<code>06:00, 09:00, 10:00, 20:00 UTC</code> / <code>11:30, 14:30, 15:30, 01:30 IST</code>) and when <code>ATR60 &lt; $1.30/min</code>, reserving bullets for swept-edge entries in active liquidity.</p>
        </div>
      </div>
    </div>
  </div>

  <!-- TAB 4 -->
  <div id="t-catalog" class="tab-pane">
    <div class="card">
      <div class="ctrl">
        <b>Select Clean-Move Horizon:</b>
        <select id="catHorizonSel" onchange="renderCatalog()"></select>
        <b>Direction:</b>
        <select id="catDirSel" onchange="renderCatalog()">
          <option value="ALL">All (LONG + SHORT)</option>
          <option value="LONG">LONG Waves Only</option>
          <option value="SHORT">SHORT Waves Only</option>
        </select>
        <b>Window:</b>
        <select id="catWinSel" onchange="renderCatalog()">
          <option value="ALL">All 24 Hours</option>
          <option value="SGE">Asia / SGE Power Window (00–02 UTC / 05:30–08:30 IST)</option>
          <option value="US">COMEX / US Power Window (12–16 UTC / 17:30–21:30 IST)</option>
        </select>
        <span id="catCountLbl" class="mono" style="font-size:12px;color:var(--gold);"></span>
      </div>
      <table>
        <thead>
          <tr>
            <th>#</th>
            <th>Ignition UTC</th>
            <th>Ignition IST</th>
            <th>Day</th>
            <th>Dir</th>
            <th style="text-align:right;">Start Px</th>
            <th style="text-align:right;">Clean Peak ($)</th>
            <th style="text-align:right;">Mins to Target / Peak</th>
            <th style="text-align:right;">MAE Before Hit</th>
            <th style="text-align:right;">Pre-60m Box ($)</th>
            <th style="text-align:right;">4:OWEN</th>
            <th style="text-align:right;">L2 Ratio</th>
            <th>Pre-Move Archetype</th>
          </tr>
        </thead>
        <tbody id="catBody"></tbody>
      </table>
    </div>
  </div>
</div>

<script>
const D = {payload_str};

function openTab(id, btn) {{
  document.querySelectorAll('.tab-pane').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById(id).classList.add('active');
  btn.classList.add('active');
}}

function renderOverview() {{
  const ch = D.clean_horizons;
  const orig = D.origin_box_position_stats || {{}};
  const keys = Object.keys(ch);
  document.getElementById('horizonBody').innerHTML = keys.map(k => {{
    const h = ch[k];
    const evs = h.events || [];
    const longs = evs.filter(e => e.dir === 'LONG').length;
    const shorts = evs.length - longs;
    const avgMfe = evs.length ? (evs.reduce((s,e)=>s+e.mfe_usd,0)/evs.length).toFixed(1) : '0.0';
    const avgMin = evs.length ? (evs.reduce((s,e)=>s+e.mins_to_target,0)/evs.length).toFixed(1) : '0.0';
    const hc = {{}};
    evs.forEach(e => {{ hc[e.hour_utc] = (hc[e.hour_utc]||0)+1; }});
    const topH = Object.entries(hc).sort((a,b)=>b[1]-a[1]).slice(0,3)
      .map(([hr,c]) => `${{String(hr).padStart(2,'0')}}:00 UTC / ${{String((Number(hr)+5)%24).padStart(2,'0')}}:30 IST (${{c}})`).join(' · ');
    const oStat = orig[k];
    return `<tr>
      <td><b>${{h.label}}</b></td>
      <td class="mono" style="text-align:right;">&le;${{h.horizon_m}}m</td>
      <td class="mono" style="text-align:right;color:var(--gold);">$${{h.min_move_usd.toFixed(0)}}+</td>
      <td class="mono" style="text-align:right;color:var(--red);">&le;$${{h.max_mae_usd.toFixed(1)}}</td>
      <td class="mono" style="text-align:right;font-weight:800;color:var(--lime);">${{h.count}}</td>
      <td class="mono" style="text-align:right;">${{longs}}L / ${{shorts}}S</td>
      <td class="mono" style="text-align:right;color:var(--gold);font-weight:700;">+$${{avgMfe}}</td>
      <td class="mono" style="text-align:right;">${{avgMin}}m</td>
      <td class="mono" style="text-align:right;color:var(--cyan);">${{oStat ? oStat.median_box60_pos_pct+'% (Edge)' : '—'}}</td>
      <td class="mono" style="text-align:right;color:#c084fc;">${{oStat ? oStat.swept_30m_liquidity_first_pct+'%' : '—'}}</td>
      <td style="font-size:11.5px;color:var(--muted);">${{topH}}</td>
    </tr>`;
  }}).join('');

  document.getElementById('liftCondBody').innerHTML = (D.precursor_condition_lift || []).map(r => `
    <tr>
      <td><b>${{r.condition}}</b></td>
      <td class="mono" style="text-align:right;">${{r.samples}}</td>
      <td class="mono" style="text-align:right;color:var(--lime);">${{r.p15_pct.toFixed(2)}}%</td>
      <td class="mono" style="text-align:right;color:var(--gold);font-weight:700;">${{r.p20_pct.toFixed(2)}}%</td>
      <td class="mono" style="text-align:right;color:${{r.lift_20>=1.4?'#4ade80':(r.lift_20<0.7?'#fb7185':'#cbd5e1')}};font-weight:800;">${{r.lift_20.toFixed(2)}}x</td>
      <td class="mono" style="text-align:right;color:var(--cyan);">${{r.p35_pct.toFixed(2)}}%</td>
    </tr>
  `).join('');

  const a20 = D.clean_horizons['30m_20usd'].archetypes || {{}};
  const a40 = D.clean_horizons['120m_40usd'].archetypes || {{}};
  const archLabels = Object.keys(a20);
  new Chart(document.getElementById('archChart'), {{
    type: 'bar',
    data: {{
      labels: archLabels.map(s => s.replace(/^\\d+\\.\\s*/, '')),
      datasets: [
        {{ label: '$20+ in <=30m (%)', data: archLabels.map(k => ((a20[k]||0)/167*100).toFixed(1)), backgroundColor: 'rgba(251,191,36,0.8)' }},
        {{ label: '$40+ in <=120m (%)', data: archLabels.map(k => ((a40[k]||0)/46*100).toFixed(1)), backgroundColor: 'rgba(6,182,212,0.8)' }}
      ]
    }},
    options: {{
      indexAxis: 'y',
      plugins: {{ legend: {{ labels: {{ color: '#cbd5e1' }} }} }},
      scales: {{
        x: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8', callback: v => v + '%' }} }},
        y: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#e2e8f0', font: {{ size: 11 }} }} }}
      }}
    }}
  }});
}}

function renderClocks() {{
  const rows = D.hourly_probability_lift || [];
  const h7 = (D.validation_7_5_months && D.validation_7_5_months.hourly_utc) || {{}};
  const sessDesc = {{
    0: 'Asia Open / Pre-SGE Positioning', 1: '🔥 Shanghai Gold Exchange (SGE 09:00 CST) Open',
    2: 'Tokyo / SGE Follow-Through', 3: 'Mid-Asia Drift', 4: 'Asia Lunch Quiet',
    5: '⚡ SGE Morning Close / Pre-Europe Surge', 6: '🚫 Asia-London Dead Handover',
    7: 'London Pre-Open', 8: 'London Cash Bullion Open', 9: '🚫 Post-London Open Dead Hour',
    10: 'Mid-London Quiet', 11: 'Pre-US Macro Positioning',
    12: '🔥 Pre-COMEX Institutional Positioning (#1 for $35/2h!)',
    13: '🔥 US 8:30 AM ET Macro Prints + COMEX Pit Open (#1 Overall!)',
    14: '🔥 NYSE Cash Open + London PM Fix Window',
    15: 'US ISM / Michigan Data + NY Morning Trend', 16: 'London Close / Europe Exit',
    17: 'NY Lunch Drift', 18: 'NY Afternoon / FOMC Window', 19: 'Late NY / FOMC Follow-Through',
    20: '🚫 Pre-Settlement Dead Zone', 22: 'CME Globex Re-Open', 23: 'Pre-Asia Positioning'
  }};

  document.getElementById('clockTableBody').innerHTML = rows.map(r => {{
    const cnt7 = h7[String(r.hour_utc)] || 0;
    const verd = r.lift15 >= 1.7 ? '<span class="pill pill-l">TIER-1 POWER WINDOW</span>'
      : (r.lift15 >= 1.3 ? '<span class="pill pill-gold">ACTIVE EXPANSION</span>'
      : (r.lift15 <= 0.45 ? '<span class="pill pill-s">DEAD ZONE (AVOID CHASING)</span>' : '<span class="pill pill-cyan">SELECTIVE ONLY</span>'));
    return `<tr>
      <td class="mono"><b>${{String(r.hour_utc).padStart(2,'0')}}:00 UTC</b></td>
      <td class="mono" style="color:var(--gold);">${{r.ist_label}}</td>
      <td>${{sessDesc[r.hour_utc] || 'Intraday Session'}}</td>
      <td class="mono" style="text-align:right;font-weight:700;color:var(--lime);">${{r.p15_pct.toFixed(2)}}%</td>
      <td class="mono" style="text-align:right;color:${{r.lift15>=1.4?'#4ade80':(r.lift15<=0.5?'#fb7185':'#cbd5e1')}};"><b>${{r.lift15.toFixed(2)}}x</b></td>
      <td class="mono" style="text-align:right;color:var(--gold);">${{r.p20_pct.toFixed(2)}}%</td>
      <td class="mono" style="text-align:right;color:var(--cyan);font-weight:700;">${{r.p35_pct.toFixed(2)}}%</td>
      <td class="mono" style="text-align:right;">${{cnt7}}</td>
      <td>${{verd}}</td>
    </tr>`;
  }}).join('');

  new Chart(document.getElementById('hrProbChart'), {{
    type: 'bar',
    data: {{
      labels: rows.map(r => `${{String(r.hour_utc).padStart(2,'0')}}u/${{r.ist_label.slice(0,5)}}`),
      datasets: [
        {{ label: 'Clean $15 / 30m (%)', data: rows.map(r => r.p15_pct), backgroundColor: 'rgba(74,222,128,0.78)' }},
        {{ label: 'Clean $35 / 2h (%)', data: rows.map(r => r.p35_pct), backgroundColor: 'rgba(56,189,248,0.82)' }}
      ]
    }},
    options: {{
      plugins: {{ legend: {{ labels: {{ color: '#cbd5e1' }} }} }},
      scales: {{
        x: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8', font: {{ size: 10 }} }} }},
        y: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8', callback: v => v + '%' }} }}
      }}
    }}
  }});

  const hrsAll = Array.from({{length:24}}, (_,i)=>i).filter(i=>i!==21);
  new Chart(document.getElementById('hr7mChart'), {{
    type: 'bar',
    data: {{
      labels: hrsAll.map(h => `${{String(h).padStart(2,'0')}}:00 UTC`),
      datasets: [{{
        label: '7.5-Month Clean $20+/30m Waves (N=897)',
        data: hrsAll.map(h => h7[String(h)] || 0),
        backgroundColor: hrsAll.map(h => [0,1,12,13,14].includes(h) ? 'rgba(251,191,36,0.88)' : 'rgba(148,163,184,0.45)')
      }}]
    }},
    options: {{
      plugins: {{ legend: {{ labels: {{ color: '#cbd5e1' }} }} }},
      scales: {{
        x: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8', font: {{ size: 10 }} }} }},
        y: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#fbbf24' }} }}
      }}
    }}
  }});
}}

function renderPredictors() {{
  const rules = D.asymmetric_directional_rules || [];
  document.getElementById('predRulesBody').innerHTML = rules.map(r => `
    <tr>
      <td style="font-size:11.5px;"><b>${{r.rule}}</b></td>
      <td class="mono"><span class="pill pill-gold">${{r.target_mode.trim()}}</span></td>
      <td class="mono" style="text-align:right;">${{r.trades}}</td>
      <td class="mono" style="text-align:right;">${{r.wr_pct.toFixed(1)}}%</td>
      <td class="mono" style="text-align:right;color:${{r.pf>=1.3?'#4ade80':(r.pf<1.0?'#fb7185':'#fbbf24')}};font-weight:800;">${{r.pf.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:${{r.is_net>=0?'#4ade80':'#fb7185'}};">${{r.is_net>=0?'+':''}}$${{r.is_net.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:${{r.oos_net>=0?'#4ade80':'#fb7185'}};font-weight:700;">${{r.oos_net>=0?'+':''}}$${{r.oos_net.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:${{r.net_usd>=0?'#4ade80':'#fb7185'}};font-weight:800;">${{r.net_usd>=0?'+':''}}$${{r.net_usd.toFixed(2)}}</td>
    </tr>
  `).join('');
}}

function initCatalog() {{
  const sel = document.getElementById('catHorizonSel');
  const keys = Object.keys(D.clean_horizons);
  sel.innerHTML = keys.map(k => `<option value="${{k}}">${{D.clean_horizons[k].label}} (${{D.clean_horizons[k].count}} waves)</option>`).join('');
  sel.value = '30m_20usd';
  renderCatalog();
}}

function renderCatalog() {{
  const hk = document.getElementById('catHorizonSel').value;
  const dir = document.getElementById('catDirSel').value;
  const win = document.getElementById('catWinSel').value;
  let evs = (D.clean_horizons[hk] && D.clean_horizons[hk].events) || [];
  if (dir !== 'ALL') evs = evs.filter(e => e.dir === dir);
  if (win === 'SGE') evs = evs.filter(e => [0,1,2].includes(e.hour_utc));
  if (win === 'US') evs = evs.filter(e => [12,13,14,15,16].includes(e.hour_utc));
  evs = [...evs].sort((a,b) => b.mfe_usd - a.mfe_usd);

  document.getElementById('catCountLbl').textContent = `Showing ${{evs.length}} clean waves (sorted by largest move)`;
  document.getElementById('catBody').innerHTML = evs.map((e, idx) => `
    <tr>
      <td class="mono">${{idx+1}}</td>
      <td class="mono">${{e.time_utc}} UTC</td>
      <td class="mono" style="color:var(--gold);">${{e.time_ist}} IST</td>
      <td>${{e.dow}}</td>
      <td><span class="pill ${{e.dir==='LONG'?'pill-l':'pill-s'}}">${{e.dir}}</span></td>
      <td class="mono" style="text-align:right;">$${{e.entry_px.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:var(--lime);font-weight:800;">+$${{e.mfe_usd.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;">${{e.mins_to_target}}m / ${{e.mins_to_peak}}m</td>
      <td class="mono" style="text-align:right;color:var(--muted);">-$${{e.mae_to_target.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;">$${{(e.pre_rng60 ?? e.rng_60m ?? 0).toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:var(--cyan);">${{e.owen_score>=0?'+':''}}${{e.owen_score.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;">${{e.l2_ratio.toFixed(2)}}</td>
      <td style="font-size:11.5px;color:#cbd5e1;">${{e.archetype || 'Clean Impulse Expansion'}}</td>
    </tr>
  `).join('');
}}

renderOverview();
renderClocks();
renderPredictors();
initCatalog();
</script>
</body>
</html>"""


def main():
    with open(SCRATCH_DEEP, "r", encoding="utf-8") as f:
        data = json.load(f)
    shutil.copy2(SCRATCH_DEEP, OUT_JSON)
    html = build_clean_move_html(data)
    with open(OUT_HTML, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"[SUCCESS] Saved Gold Clean-Move Forensics JSON -> {OUT_JSON} ({os.path.getsize(OUT_JSON)/1024:.1f} KB)")
    print(f"[SUCCESS] Saved Gold Clean-Move Forensics HTML -> {OUT_HTML} ({os.path.getsize(OUT_HTML)/1024:.1f} KB)")


if __name__ == "__main__":
    main()
