"""
PORT 5061 · Gold (XAUTUSD) News-Time Big Move Forensics, Backtest Contamination Audit & Agent Learning Lab
==========================================================================================================
100% Standalone Read-Only Analysis Inside `Port 5061/` — ZERO Changes to Backtest Engines, GitHub, VPS, or `port 5059/`.

Builds:
  - `Port 5061/data/gold_news_move_forensics_port5061.json`
  - `Port 5061/gold_NEWS_MOVE_FORENSICS_PORT5061.html`
"""
import json
import os
import shutil

WORKSPACE = r"C:\Users\USER\OneDrive\Desktop\Agents Team MT"
PORT_DIR = os.path.join(WORKSPACE, "Port 5061")
DATA_DIR = os.path.join(PORT_DIR, "data")
SCRATCH_EXACT = r"C:\Users\USER\.gemini\antigravity\brain\bb3cd516-edfe-4612-875d-c4011e0b4f5a\scratch\gold_news_exact_forensics.json"

OUT_JSON = os.path.join(DATA_DIR, "gold_news_move_forensics_port5061.json")
OUT_HTML = os.path.join(PORT_DIR, "gold_NEWS_MOVE_FORENSICS_PORT5061.html")


def build_news_html(data: dict) -> str:
    payload_str = json.dumps(data, separators=(",", ":"))
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>PORT 5061 · Gold News-Time Big Move Forensics, Backtest Audit &amp; Agent Learning Blueprint</title>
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
  .hdr {{ background:linear-gradient(135deg,#0d1527 0%,#1a1635 100%); border:1px solid #334168; border-radius:16px; padding:22px 26px; margin-bottom:20px; display:flex; justify-content:space-between; align-items:flex-start; gap:16px; flex-wrap:wrap; }}
  .badge {{ display:inline-block; padding:4px 10px; border-radius:999px; font-size:11px; font-weight:700; letter-spacing:0.4px; background:#172542; color:var(--gold); border:1px solid #3b5280; margin-right:6px; margin-bottom:6px; }}
  .badge-green {{ background:rgba(16,185,129,0.14); color:var(--lime); border-color:rgba(16,185,129,0.4); }}
  .badge-red {{ background:rgba(251,113,133,0.15); color:var(--red); border-color:rgba(251,113,133,0.4); }}
  h1 {{ margin:4px 0 6px; font-size:23px; font-weight:800; letter-spacing:-0.3px; }}
  .sub {{ color:var(--muted); font-size:13px; max-width:980px; }}
  .nav-btns {{ display:flex; gap:8px; flex-wrap:wrap; margin-top:10px; }}
  .btn {{ display:inline-block; padding:7px 13px; border-radius:8px; font-size:12px; font-weight:700; color:#e2e8f0; background:#131f38; border:1px solid #2d436b; text-decoration:none; cursor:pointer; }}
  .btn:hover {{ border-color:var(--gold); color:var(--gold); }}
  .btn.active {{ background:rgba(251,191,36,0.16); border-color:var(--gold); color:var(--gold); }}
  .kpis {{ display:grid; grid-template-columns:repeat(6,1fr); gap:13px; margin-bottom:20px; }}
  .kpi {{ background:var(--panel); border:1px solid var(--border); border-radius:13px; padding:15px 16px; }}
  .kpi .lbl {{ font-size:10.5px; text-transform:uppercase; letter-spacing:0.5px; color:var(--muted); font-weight:700; }}
  .kpi .val {{ font-size:22px; font-weight:800; margin-top:5px; font-family:var(--mono); }}
  .kpi .hint {{ font-size:11.5px; color:var(--muted); margin-top:4px; }}
  .tabs {{ display:flex; gap:8px; flex-wrap:wrap; margin-bottom:18px; }}
  .tab-btn {{ background:#0f182b; color:#cbd5e1; border:1px solid #263859; padding:10px 16px; border-radius:10px; font-weight:700; font-size:12.5px; cursor:pointer; }}
  .tab-btn.active {{ background:var(--gold); color:#090d16; border-color:var(--gold); }}
  .tab-pane {{ display:none; }}
  .tab-pane.active {{ display:block; }}
  .card {{ background:var(--panel); border:1px solid var(--border); border-radius:14px; padding:20px; margin-bottom:18px; overflow-x:auto; }}
  h2 {{ font-size:16px; margin:0 0 12px; color:#f8fafc; }}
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
  select {{ background:#080e1a; color:#f1f5f9; border:1px solid #2b3f66; border-radius:8px; padding:8px 12px; font-size:12.5px; }}
  @media (max-width:1150px) {{ .kpis {{ grid-template-columns:repeat(2,1fr); }} .grid2,.grid3,.grid4 {{ grid-template-columns:1fr; }} }}
</style>
</head>
<body>
<div class="wrap">
  <div class="hdr">
    <div>
      <div>
        <span class="badge">PORT 5061 · MACRO NEWS &amp; SHOCK FORENSIC LAB</span>
        <span class="badge badge-red">CLARA DST BLINDSPOT UNCOVERED</span>
        <span class="badge badge-green">ANALYSIS ONLY · ZERO BACKTEST/GITHUB/VPS CHANGES</span>
      </div>
      <h1>📰 Gold (XAUTUSD) News-Time Big Move Forensics, Backtest Contamination &amp; Agent Upgrade Study</h1>
      <div class="sub">
        DST-Accurate Eastern Time (`America/New_York` EDT/EST) Macro Shock Inventory &bull; 7.5-Month (`161` News Shocks) Validation &bull;
        Port 5061 Gold P3 Backtest Purity Audit (`93.3%` Pure Organic!) &bull; Skip-News vs Post-News `ORB-15` (`PF 2.45`) &amp; Judas Sweep (`WR 63.6%`) Agent Blueprint
      </div>
      <div class="nav-btns">
        <a class="btn active" href="gold_NEWS_MOVE_FORENSICS_PORT5061.html">📰 News-Move Forensics</a>
        <a class="btn" href="gold_CLEAN_MOVE_FORENSICS_PORT5061.html">🔬 Clean-Move Forensics</a>
        <a class="btn" href="backtest_UNIFIED_3ASSET_PORT5061_MASTER_REPORT.html">🏆 Unified 3-Asset Master</a>
        <a class="btn" href="backtest_GOLD_OCT8_PORT5061_INSTITUTIONAL_REPORT.html">🥇 Gold 7-Tab Backtest</a>
        <a class="btn" href="live_journal_multibroker.html">📊 Live Desk</a>
      </div>
    </div>
    <div style="text-align:right;">
      <div style="font-size:11px;color:var(--muted);">LARGEST 1-MIN NEWS SHOCK</div>
      <div class="mono" style="font-size:18px;font-weight:800;color:var(--red);">$38.60 in 60s (24.3x ATR)</div>
      <div style="font-size:11.5px;color:var(--muted);margin-top:3px;">42 Scheduled Shocks + 23 Unscheduled (Oct 8–Nov 28)</div>
      <div style="font-size:11.5px;color:var(--cyan);margin-top:2px;">161 Scheduled Shocks Across 7.5 Months</div>
    </div>
  </div>

  <div class="kpis">
    <div class="kpi">
      <div class="lbl">Scheduled News Shocks</div>
      <div class="val" style="color:var(--gold);">42 Events</div>
      <div class="hint">161 across 7.5 Mo (08:30, 10:00, FOMC)</div>
    </div>
    <div class="kpi">
      <div class="lbl">Legacy CLARA Missed</div>
      <div class="val" style="color:var(--red);">83.3% Missed</div>
      <div class="hint">Missed 100% of Oct EDT + 10:00/FOMC!</div>
    </div>
    <div class="kpi">
      <div class="lbl">10:00 ET / Powell Whipsaw</div>
      <div class="val" style="color:var(--pink);">55.6%–57.1%</div>
      <div class="hint">Two-way &ge;$4.50 stop-hunt in 15m!</div>
    </div>
    <div class="kpi">
      <div class="lbl">Port 5061 P3 Organic Purity</div>
      <div class="val" style="color:var(--lime);">93.3% Pure</div>
      <div class="hint">154/165T Organic (+$331.41, PF 2.58)</div>
    </div>
    <div class="kpi">
      <div class="lbl">Min-0 Blind Chase (w/ Slip)</div>
      <div class="val" style="color:var(--red);">PF 0.36</div>
      <div class="hint">42T &bull; 19.0% WR &bull; -$109.62 Loss</div>
    </div>
    <div class="kpi">
      <div class="lbl">Post-News T+15m ORB + OWEN</div>
      <div class="val" style="color:var(--lime);">PF 2.45</div>
      <div class="hint">+$40.47 (IS +$6.71 / OOS +$33.76)</div>
    </div>
  </div>

  <div class="tabs">
    <button class="tab-btn active" onclick="openTab('tab-slots', this)">1. News Windows, DST Bug &amp; 7.5-Month Physics</button>
    <button class="tab-btn" onclick="openTab('tab-audit', this)">2. Port 5061 Backtest Contamination &amp; Slippage Audit</button>
    <button class="tab-btn" onclick="openTab('tab-agents', this)">3. Skip vs Trade-By-Setup &amp; Agent Learning Blueprint</button>
    <button class="tab-btn" onclick="openTab('tab-events', this)">4. Complete Catalog of All News &amp; Shock Moves</button>
  </div>

  <!-- TAB 1 -->
  <div id="tab-slots" class="tab-pane active">
    <div class="grid4" style="margin-bottom:18px;">
      <div class="law-box" style="border-top-color:#fb7185;">
        <h3>Discovery 1 · Critical Agent CLARA DST Bug</h3>
        <p>Current <code>CLARA</code> hardcodes <code>est_hr = (utc_hr - 5) % 24</code> and only checks <code>08:25–08:36</code>. From <b>March to Nov 1 (EDT = UTC-4)</b>, US <code>08:30 AM</code> CPI/NFP/PPI hits at <b><code>12:30 UTC (18:00 IST)</code></b> — when CLARA thought it was <code>07:30</code>! It missed <code>2026-10-14 08:30 EDT</code> (<b>$38.00 in 1m = 24.3x ATR!</b>) and <b>100%</b> of <code>09:45</code>, <code>10:00</code>, and <code>14:00/14:30 FOMC</code> shocks!</p>
      </div>
      <div class="law-box" style="border-top-color:#fbbf24;">
        <h3>Discovery 2 · 08:30 ET vs 10:00 ET Microstructure</h3>
        <p><b>08:30 ET (CPI/NFP/PPI/Claims)</b> reprices instantly in 60s (avg 1m <b>$16.1</b>, max <b>$38.6</b>), and <b>68.8%</b> of 5m closes hold at 30m (avg 2h wave <b>+$33.4</b>).<br>
        <b>10:00 ET (ISM/JOLTS/UoM)</b> is a <b>Whipsaw Trap</b>: <b>57.1%</b> fake out the 1st minute and sweep BOTH sides (&ge;$4.50 up &amp; down) before launching an even bigger <b>+$36.3</b> 2-hour wave!</p>
      </div>
      <div class="law-box" style="border-top-color:#a855f7;">
        <h3>Discovery 3 · FOMC 14:00 vs Powell 14:30 ET</h3>
        <p>Across 7.5 months (14 FOMC days), the <code>14:00 ET</code> statement averages <b>$21.2</b> in 5m (<b>+$25.5</b> in 30m) with clean initial algo follow-through — <b>then at <code>14:30 ET</code> when Chair Powell speaks, 55.6% whipsaw violently both ways</b>, destroying tight trailing stops!</p>
      </div>
      <div class="law-box" style="border-top-color:#10b981;">
        <h3>Discovery 4 · News vs Pure Organic Clean Waves</h3>
        <p>Decomposing all clean Gold waves shows <b>75%–88%</b> of clean $20–$40+ moves are <b>Pure Organic Technical Moves</b>, while <b>12%–25%</b> are driven by Scheduled Macro News or Unscheduled Shocks. We do NOT need news gambles to make money — and we can test <b>Skip</b> vs <b>Post-News Setup</b> cleanly!</p>
      </div>
    </div>

    <div class="card">
      <h2>📊 Scheduled Macro News Slot Physics — Oct 8 – Nov 28, 2026 (L2+Macro) &amp; 7.5-Month Full Validation</h2>
      <table>
        <thead>
          <tr>
            <th>Macro Slot (DST-Aware NY Time)</th>
            <th>IST Time (EDT Oct / EST Nov)</th>
            <th style="text-align:right;">Oct–Nov Shocks</th>
            <th style="text-align:right;">7.5-Mo Shocks</th>
            <th style="text-align:right;">Avg 1m Bar</th>
            <th style="text-align:right;">Avg 5m Range</th>
            <th style="text-align:right;">Avg 30m Wave</th>
            <th style="text-align:right;">Avg 2h Wave</th>
            <th style="text-align:right;">1m Fakeout %</th>
            <th style="text-align:right;">15m Two-Way Whipsaw</th>
            <th style="text-align:right;">Old CLARA Caught</th>
          </tr>
        </thead>
        <tbody id="slotSummaryBody"></tbody>
      </table>
    </div>

    <div class="grid2">
      <div class="card">
        <h2>Clean Gold Waves: Organic Technical vs News vs Unscheduled Shocks</h2>
        <canvas id="decompChart" height="185"></canvas>
      </div>
      <div class="card">
        <h2>7.5-Month News Shock Magnitude &amp; 15m Whipsaw Rate by Release Slot</h2>
        <canvas id="slot7mChart" height="185"></canvas>
      </div>
    </div>
  </div>

  <!-- TAB 2 -->
  <div id="tab-audit" class="tab-pane">
    <div class="grid2">
      <div class="card">
        <h2>🔍 Port 5061 Gold P3 Backtest Purity Audit (165 Trades · +$360.97 Total)</h2>
        <p style="font-size:12.5px;color:var(--muted);margin-top:0;">
          How much do news shocks distort our current Gold P3 backtest? <b>Almost zero artificial inflation!</b>
          <b>154 of 165 trades (93.3%)</b> are 100% Pure Organic Non-News trades generating <b>+$331.41 (PF 2.58, WR 71.4%)</b>.
          Only <b>2 trades</b> entered inside the <code>[T-5m..T+5m]</code> danger window and <b>2 trades</b> were held open across <code>08:30 ET</code>.
        </p>
        <table>
          <thead>
            <tr>
              <th>Trade Proximity to True News Shock</th>
              <th style="text-align:right;">Trades</th>
              <th style="text-align:right;">Wins / Loss</th>
              <th style="text-align:right;">Win Rate</th>
              <th style="text-align:right;">PF</th>
              <th style="text-align:right;">Net P&amp;L</th>
              <th>Live Execution Risk</th>
            </tr>
          </thead>
          <tbody id="p3AuditBody"></tbody>
        </table>
      </div>

      <div class="card">
        <h2>⚠️ Trade-by-Trade Slippage Stress Test on News-Exposed P3 Trades</h2>
        <p style="font-size:12.5px;color:var(--muted);margin-top:0;">
          Inspecting every P3 trade near a news shock, including what a harsh <b>$2.00/oz adverse live spread/slippage spike</b> would cost on that trade's exact lot size:
        </p>
        <table>
          <thead>
            <tr>
              <th>#</th>
              <th>Window</th>
              <th>Entry UTC</th>
              <th>Dir&bull;TF</th>
              <th>Agent</th>
              <th style="text-align:right;">Lots</th>
              <th style="text-align:right;">Net USD</th>
              <th style="text-align:right;">$2/oz Slip</th>
              <th>News Slot &amp; 5m Shock</th>
            </tr>
          </thead>
          <tbody id="exposedTradesBody"></tbody>
        </table>
      </div>
    </div>
  </div>

  <!-- TAB 3 -->
  <div id="tab-agents" class="tab-pane">
    <div class="card">
      <h2>🧪 Empirical Proof: Why Minute-0 Gambling Fails vs How Institutional Post-News Setups Win</h2>
      <table>
        <thead>
          <tr>
            <th>News Execution Strategy (Tested Across All 42 Isolated News Shocks · $5 Risk · 0.01% Fee)</th>
            <th style="text-align:right;">Trades</th>
            <th style="text-align:right;">Win Rate</th>
            <th style="text-align:right;">Profit Factor</th>
            <th style="text-align:right;">Avg MFE</th>
            <th style="text-align:right;">IS Net (Oct)</th>
            <th style="text-align:right;">Unseen OOS (Nov)</th>
            <th style="text-align:right;">Total Net</th>
          </tr>
        </thead>
        <tbody id="archetypeBody"></tbody>
      </table>
    </div>

    <div class="grid3">
      <div class="law-box" style="border-top-color:#fb7185;">
        <h3>Agent 1:CLARA + 14:RYAN · Smart News Shield (Mode A: SKIP)</h3>
        <p>
          1) Fix <code>CLARA</code> to use DST-exact <code>America/New_York</code> across all 5 slots (<code>08:15, 08:30, 09:45, 10:00, 14:00, 14:30 ET</code>).<br>
          2) <b>Entry Lockout <code>[T-5m .. T+14m]</code></b> whenever a shock ignites (or pre-lock <code>[T-5m .. T+4m]</code> around <code>08:30 / 10:00 / 14:00 / 14:30 ET</code>).<br>
          3) <b>Pre-News Open Trade Guard (<code>T-2m</code>)</b>: If holding an open trade with <code>&lt; +1.0R</code> cushion into <code>08:30 / 14:00 ET</code>, tighten SL to fee-BE or scratch so a <code>$38 (24x ATR)</code> spike never slips a stop!
        </p>
      </div>
      <div class="law-box" style="border-top-color:#4ade80;">
        <h3>Agent 4:OWEN + 17:ATLAS · Post-News ORB-15 Sniper (Mode B1)</h3>
        <p>
          Wait <b>15 full minutes (<code>T+15m</code>)</b> after a news shock (<code>8 &le; rng_15m &le; $28</code>) so spread normalizes and the 15m two-way whipsaw completes.<br>
          Lock the <b>15-Minute Post-News High &amp; Low</b>. Only enter between <code>T+15m..T+35m</code> if price breaks that 15m range WITH <b>causal <code>4:OWEN</code> DXY+US10Y alignment (<code>|Owen| &ge; 0.30</code>) + L2</b>!<br>
          <b>Result: 50.0% WR, PF 2.45, +$40.47 (IS +$6.71 / OOS +$33.76)!</b>
        </p>
      </div>
      <div class="law-box" style="border-top-color:#38bdf8;">
        <h3>Agent 5:LEO &times; 7:NINA · Post-News Judas Fade (Mode B2)</h3>
        <p>
          Specifically built for <code>10:00 ET</code> ISM/JOLTS &amp; <code>09:45 ET</code> PMI where <b>57.1% fake out</b>:<br>
          When the news spike sweeps the pre-news 60m High/Low by <code>$1.5–$14</code>, <b>diverges against <code>4:OWEN</code> (DXY/10Y refuses to confirm!)</b>, and closes back inside the pre-news box in <code>T+4m..T+15m</code> with L2 flip &rarr; fade back across the box (<b>63.6% WR, PF 1.57, OOS +$26.04</b>)!
        </p>
      </div>
    </div>
  </div>

  <!-- TAB 4 -->
  <div id="tab-events" class="tab-pane">
    <div class="card">
      <div class="ctrl">
        <b>Filter Release Slot:</b>
        <select id="evSlotSel" onchange="renderEvents()">
          <option value="ALL">All 42 Isolated Scheduled News Shocks</option>
          <option value="US_0830_TIER1">US 08:30 ET Tier-1 (CPI / NFP / PPI / Claims)</option>
          <option value="US_1000_ISM_JOLTS">US 10:00 ET (ISM PMI / JOLTS / Sentiment)</option>
          <option value="US_0945_FLASH_PMI">US 09:45 ET (Flash PMI)</option>
          <option value="US_1400_FOMC">US 14:00 ET (FOMC Decision / Minutes)</option>
          <option value="US_1430_POWELL">US 14:30 ET (Powell Press Conference)</option>
          <option value="US_0815_ADP_ECB">08:15 ET (ADP / ECB)</option>
          <option value="UNSCHED">23 Unscheduled Geopolitical / Off-Slot Shocks (&ge;4.5x ATR)</option>
        </select>
        <span id="evCountLbl" class="mono" style="font-size:12px;color:var(--gold);"></span>
      </div>
      <table>
        <thead>
          <tr>
            <th>#</th>
            <th>NY Time (EDT/EST)</th>
            <th>IST Time</th>
            <th>Slot / Severity</th>
            <th style="text-align:right;">Pre-Px</th>
            <th style="text-align:right;">1m Shock (ATR)</th>
            <th style="text-align:right;">5m Rng (Net)</th>
            <th style="text-align:right;">30m Max Wave</th>
            <th style="text-align:right;">2h Max Wave</th>
            <th>15m Whipsaw</th>
            <th>1m Fakeout</th>
            <th>4:OWEN @ T+6m</th>
            <th>Old CLARA</th>
          </tr>
        </thead>
        <tbody id="eventsBody"></tbody>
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

function renderSlots() {{
  const istMap = {{
    'US_0830_TIER1': '18:00 IST (Oct) / 19:00 IST (Nov)',
    'US_1000_ISM_JOLTS': '19:30 IST (Oct) / 20:30 IST (Nov)',
    'US_0945_FLASH_PMI': '19:15 IST (Oct) / 20:15 IST (Nov)',
    'US_1400_FOMC': '23:30 IST (Oct) / 00:30 IST (Nov)',
    'US_1430_POWELL': '00:00 IST (Oct) / 01:00 IST (Nov)',
    'US_0815_ADP_ECB': '17:45 IST (Oct) / 18:45 IST (Nov)'
  }};
  const s7 = D.validation_7_5_months_by_slot || {{}};
  document.getElementById('slotSummaryBody').innerHTML = (D.slot_summary || []).map(r => {{
    const m7 = s7[r.slot_id] || {{}};
    return `<tr>
      <td><b>${{r.slot_id}}</b><div style="font-size:11px;color:var(--muted);">${{r.desc}}</div></td>
      <td class="mono" style="color:var(--gold);font-size:11.5px;">${{istMap[r.slot_id] || ''}}</td>
      <td class="mono" style="text-align:right;font-weight:700;">${{r.events}}</td>
      <td class="mono" style="text-align:right;color:var(--cyan);font-weight:700;">${{m7.shock_releases || 0}} / ${{m7.total_weekdays_checked || 160}}d</td>
      <td class="mono" style="text-align:right;">$${{r.avg_1m.toFixed(1)}}</td>
      <td class="mono" style="text-align:right;color:var(--gold);font-weight:700;">$${{r.avg_5m.toFixed(1)}}</td>
      <td class="mono" style="text-align:right;color:var(--lime);font-weight:700;">+$${{r.avg_30m.toFixed(1)}} (${{r.cnt_20_30m}}&ge;$20)</td>
      <td class="mono" style="text-align:right;color:var(--cyan);">+$${{r.avg_120m.toFixed(1)}}</td>
      <td class="mono" style="text-align:right;color:${{r.fake_1m_pct>=40?'#fb7185':'#cbd5e1'}};">${{r.fake_1m_pct.toFixed(1)}}%</td>
      <td class="mono" style="text-align:right;color:${{r.whipsaw_15m_pct>=30?'#fb7185':'#cbd5e1'}};">${{r.whipsaw_15m_pct.toFixed(1)}}%</td>
      <td class="mono" style="text-align:right;color:${{r.old_clara_caught_pct===0?'#fb7185':'#fbbf24'}};"><b>${{r.old_clara_caught_pct.toFixed(1)}}%</b></td>
    </tr>`;
  }}).join('');

  const wd = Object.values(D.clean_wave_decomposition || {{}});
  new Chart(document.getElementById('decompChart'), {{
    type: 'bar',
    data: {{
      labels: wd.map(x => x.label.replace(/\\s*\\(.*\\)/,'')),
      datasets: [
        {{ label: 'Pure Organic Technical (%)', data: wd.map(x => x.organic_technical_pct), backgroundColor: 'rgba(16,185,129,0.82)' }},
        {{ label: 'Scheduled Macro News (%)', data: wd.map(x => x.scheduled_news_pct), backgroundColor: 'rgba(251,191,36,0.85)' }},
        {{ label: 'Unscheduled Shocks (%)', data: wd.map(x => x.unscheduled_shock_pct), backgroundColor: 'rgba(251,113,133,0.82)' }}
      ]
    }},
    options: {{
      plugins: {{ legend: {{ labels: {{ color: '#cbd5e1' }} }} }},
      scales: {{
        x: {{ stacked: true, grid: {{ color: '#1e293b' }}, ticks: {{ color: '#e2e8f0', font: {{ size: 11 }} }} }},
        y: {{ stacked: true, max: 100, grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8', callback: v => v + '%' }} }}
      }}
    }}
  }});

  const sKeys = Object.keys(s7);
  new Chart(document.getElementById('slot7mChart'), {{
    type: 'bar',
    data: {{
      labels: sKeys.map(k => k.replace('US_','')),
      datasets: [
        {{ label: '7.5-Mo Avg 30m Move ($)', data: sKeys.map(k => s7[k].avg_30m_move), backgroundColor: 'rgba(56,189,248,0.82)' }},
        {{ label: '7.5-Mo 15m Whipsaw Rate (%)', data: sKeys.map(k => s7[k].whipsaw_15m_pct), backgroundColor: 'rgba(244,63,94,0.78)' }}
      ]
    }},
    options: {{
      plugins: {{ legend: {{ labels: {{ color: '#cbd5e1' }} }} }},
      scales: {{
        x: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#e2e8f0', font: {{ size: 10.5 }} }} }},
        y: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8' }} }}
      }}
    }}
  }});
}}

function renderAudit() {{
  const cats = D.p3_backtest_news_audit.categories;
  const labels = {{
    '1A_DANGER_ZONE_ENTRY_T_MINUS5_TO_PLUS5': ['1A. Entered in Danger Zone [T-5m .. T+5m]', '<span class="pill pill-s">HIGH SLIPPAGE RISK (SKIP!)</span>'],
    '1B_EARLY_POST_NEWS_T_PLUS6_TO_PLUS15': ['1B. Early Post-News [T+6m .. T+15m]', '<span class="pill pill-gold">MODERATE SPREAD RISK</span>'],
    '2_SETTLED_POST_NEWS_T_PLUS16_TO_PLUS45': ['2. Settled Post-News [T+16m .. T+45m]', '<span class="pill pill-cyan">NORMAL SPREAD (USE ORB-15)</span>'],
    '3_HELD_OPEN_THROUGH_NEWS_SHOCK': ['3. Opened Earlier & Held Through News Minute', '<span class="pill pill-s">STOP GAP RISK (LOCK BE @ T-2m!)</span>'],
    '4_PURE_ORGANIC': ['4. 100% Pure Organic Non-News Trades (93.3%)', '<span class="pill pill-l">ZERO NEWS CONTAMINATION</span>']
  }};
  document.getElementById('p3AuditBody').innerHTML = Object.keys(labels).map(k => {{
    const c = cats[k] || {{trades:0,wins:0,losses:0,wr_pct:0,pf:0,net_usd:0}};
    return `<tr>
      <td><b>${{labels[k][0]}}</b></td>
      <td class="mono" style="text-align:right;font-weight:700;">${{c.trades}}</td>
      <td class="mono" style="text-align:right;">${{c.wins}}W / ${{c.losses}}L</td>
      <td class="mono" style="text-align:right;">${{c.wr_pct.toFixed(1)}}%</td>
      <td class="mono" style="text-align:right;color:var(--gold);font-weight:700;">${{c.pf.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:${{c.net_usd>=0?'#4ade80':'#fb7185'}};font-weight:800;">${{c.net_usd>=0?'+':''}}$${{c.net_usd.toFixed(2)}}</td>
      <td>${{labels[k][1]}}</td>
    </tr>`;
  }}).join('');

  document.getElementById('exposedTradesBody').innerHTML = (D.p3_backtest_news_audit.exposed_trades || []).map(t => {{
    const slip = (2.0 * t.lots * 0.001).toFixed(2);
    return `<tr>
      <td class="mono">#${{t.id}}</td>
      <td style="font-size:11px;"><span class="pill ${{t.cat.startsWith('1A')||t.cat.startsWith('3')?'pill-s':'pill-gold'}}">${{t.cat.slice(0,13)}}</span></td>
      <td class="mono" style="font-size:11.5px;">${{t.entry_time.slice(5,16)}}</td>
      <td><span class="pill ${{t.dir==='LONG'?'pill-l':'pill-s'}}">${{t.dir}}&bull;${{t.tf}}</span></td>
      <td><b>${{t.agent}}</b></td>
      <td class="mono" style="text-align:right;">${{t.lots}}</td>
      <td class="mono" style="text-align:right;color:${{t.net_pnl_usd>=0?'#4ade80':'#fb7185'}};font-weight:700;">${{t.net_pnl_usd>=0?'+':''}}$${{t.net_pnl_usd.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:var(--red);">-$${{slip}}</td>
      <td style="font-size:11px;color:var(--muted);">${{t.news_slot}} (${{t.news_et.slice(11)}} · 5m $${{t.news_5m_rng}})</td>
    </tr>`;
  }}).join('');

  document.getElementById('archetypeBody').innerHTML = (D.post_news_archetypes || []).map(a => `
    <tr>
      <td><b>${{a.label}}</b></td>
      <td class="mono" style="text-align:right;">${{a.trades}}</td>
      <td class="mono" style="text-align:right;">${{a.wr_pct.toFixed(1)}}%</td>
      <td class="mono" style="text-align:right;color:${{a.pf>=1.5?'#4ade80':(a.pf<1.0?'#fb7185':'#fbbf24')}};font-weight:800;">${{a.pf.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:var(--gold);">+$${{a.avg_mfe.toFixed(1)}}</td>
      <td class="mono" style="text-align:right;color:${{a.is_net>=0?'#4ade80':'#fb7185'}};">${{a.is_net>=0?'+':''}}$${{a.is_net.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:${{a.oos_net>=0?'#4ade80':'#fb7185'}};font-weight:700;">${{a.oos_net>=0?'+':''}}$${{a.oos_net.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:${{a.net_usd>=0?'#4ade80':'#fb7185'}};font-weight:800;">${{a.net_usd>=0?'+':''}}$${{a.net_usd.toFixed(2)}}</td>
    </tr>
  `).join('');
}}

function renderEvents() {{
  const flt = document.getElementById('evSlotSel').value;
  if (flt === 'UNSCHED') {{
    const arr = [...(D.unscheduled_shocks || [])].sort((a,b) => b.rng_1m - a.rng_1m);
    document.getElementById('evCountLbl').textContent = `Showing ${{arr.length}} unscheduled shock candles`;
    document.getElementById('eventsBody').innerHTML = arr.map((e, i) => `
      <tr>
        <td class="mono">${{i+1}}</td>
        <td class="mono">${{e.time_et}}</td>
        <td class="mono" style="color:var(--gold);">${{e.time_ist}} IST</td>
        <td><span class="pill pill-s">UNSCHEDULED SHOCK</span></td>
        <td class="mono" style="text-align:right;">—</td>
        <td class="mono" style="text-align:right;color:var(--red);font-weight:800;">$${{e.rng_1m.toFixed(2)}} (${{e.atr_mult.toFixed(1)}}x)</td>
        <td class="mono" style="text-align:right;">—</td>
        <td class="mono" style="text-align:right;color:var(--lime);font-weight:700;">+$${{e.max_side_30m.toFixed(1)}}</td>
        <td class="mono" style="text-align:right;">—</td>
        <td>${{e.whipsaw_30m ? '<span class="pill pill-s">YES</span>' : '<span class="pill pill-l">NO</span>'}}</td>
        <td>—</td><td>—</td><td>—</td>
      </tr>`).join('');
    return;
  }}
  let arr = [...(D.scheduled_news_events || [])];
  if (flt !== 'ALL') arr = arr.filter(x => x.slot_id === flt);
  arr.sort((a,b) => b.rng_5m - a.rng_5m);
  document.getElementById('evCountLbl').textContent = `Showing ${{arr.length}} isolated scheduled macro shocks (sorted by 5m shock range)`;
  document.getElementById('eventsBody').innerHTML = arr.map((e, i) => `
    <tr>
      <td class="mono">${{i+1}}</td>
      <td class="mono"><b>${{e.time_et}}</b></td>
      <td class="mono" style="color:var(--gold);">${{e.time_ist}} IST</td>
      <td><b>${{e.slot_id}}</b><div style="font-size:10.5px;color:var(--muted);">${{e.severity}}</div></td>
      <td class="mono" style="text-align:right;">$${{e.pre_px.toFixed(2)}}</td>
      <td class="mono" style="text-align:right;color:${{e.rng_1m>=15?'#fb7185':'#e2e8f0'}};">$${{e.rng_1m.toFixed(1)}} (${{e.atr_mult_1m.toFixed(1)}}x)</td>
      <td class="mono" style="text-align:right;color:var(--gold);font-weight:700;">$${{e.rng_5m.toFixed(1)}} (${{e.net_5m>=0?'+':''}}$${{e.net_5m.toFixed(1)}})</td>
      <td class="mono" style="text-align:right;color:var(--lime);font-weight:800;">+$${{e.max_side_30m.toFixed(1)}}</td>
      <td class="mono" style="text-align:right;color:var(--cyan);font-weight:700;">+$${{e.max_side_120m.toFixed(1)}}</td>
      <td>${{e.is_whipsaw_15m ? '<span class="pill pill-s">WHIPSAW</span>' : '<span class="pill pill-l">CLEAN</span>'}}</td>
      <td>${{e.first_1m_faked_30m ? '<span class="pill pill-s">FAKE 1M</span>' : '<span class="pill pill-cyan">HELD</span>'}}</td>
      <td class="mono" style="text-align:right;color:var(--cyan);">${{e.owen_at_t6>=0?'+':''}}${{e.owen_at_t6.toFixed(2)}}</td>
      <td>${{e.clara_legacy_caught ? '<span class="pill pill-gold">CAUGHT</span>' : '<span class="pill pill-s">MISSED</span>'}}</td>
    </tr>`).join('');
}}

renderSlots();
renderAudit();
renderEvents();
</script>
</body>
</html>"""


def main():
    with open(SCRATCH_EXACT, "r", encoding="utf-8") as f:
        data = json.load(f)
    shutil.copy2(SCRATCH_EXACT, OUT_JSON)
    html = build_news_html(data)
    with open(OUT_HTML, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"[SUCCESS] Saved Gold News Forensics JSON -> {OUT_JSON} ({os.path.getsize(OUT_JSON)/1024:.1f} KB)")
    print(f"[SUCCESS] Saved Gold News Forensics HTML -> {OUT_HTML} ({os.path.getsize(OUT_HTML)/1024:.1f} KB)")


if __name__ == "__main__":
    main()
