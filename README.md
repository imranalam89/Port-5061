# Port 5061 — Cycle-8 Alpha Hybrid 3-Asset Live Multi-Broker Engine

Production 24/7 trading daemon (`hostinger_port5061_live.py`) and full-control `live_journal_multibroker.html` command desk running **Port 5061 Cycle-8 Alpha Hybrid** (`Ethereum ETHUSD V4` + `Gold XAUTUSD V3` + `Bitcoin BTCUSD V4` + Co-Executed Live-L2 `V3_L2` Sleeve) on dedicated **TCP Port `5061`** with **100% Pure Python 3 Standard Library** (`0` third-party `pip` packages required on VPS).

---

## 1. Verified 1-Year Cycle-8 Champion Strategies (`$100` Start Equity, Real Delta Fees + 18% GST)

| Asset & Strategy | 1-Yr Net Profit (`RISK_USD` Conviction-Scaled) | Strict `$5` Flat (`MAX_RISK_USD`) | Win Rate | Profit Factor | Max DD | Replay Audit Errors |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. Ethereum (`ETHUSD` Cycle-8 V4)** | **+$1,582.11** (`501` tr) | **+$1,066.19** | **70.06%** | **2.65** | **-5.26%** | **0 / 501** |
| **2. Gold (`XAUTUSD` Cycle-8 V3)** | **+$1,371.48** (`579` tr) | **+$1,048.85** | **69.26%** | **2.22** | **-5.86%** | **0 / 579** |
| **3. Bitcoin (`BTCUSD` Cycle-8 V4)** | **+$1,254.50** (`306` tr) | **+$922.99** | **75.16%** | **4.02** | **-4.74%** | **0 / 306** |
| **Combined 3-Pair Portfolio (`1,386` Trades)** | **+$4,208.09** | **+$3,038.03** | **70.85%** | **2.73** | — | **0 / 1,386** |

### Live-Market Execution & Multi-Delta Shared SL/TP Guarantees
- **Zero Live Overtrading**: Cycle-8 PA signals evaluate strictly on completed `15m / 30m / 1h / 4h` candle boundaries (`0` `1m` rolling entries; synthetic delayed fallback candles never open trades; lifecycle ratchets/trails execute strictly on closed `1m` bars).
- **100% Shared Preset SL, Preset TP1, Preset TP2 & Trailing SL Across All Delta Accounts**: Canonical tick-rounded `chart_entry_px`, `chart_init_sl`, `chart_tp1_px`, and `chart_tp2_px` are computed once per signal and shared identically across Live Delta #1, Live Delta #2, and Paper Delta accounts (`p61_` isolated client order IDs).
- **Multi-Resolution Startup Primer + Infinite Uptime Rolling**: Seeds `365` `1d`, `1,000` `4h`, `1,500` `1h`, `1,500` `30m`, `1,500` `15m` + `24,000` `1m` official Delta candles on boot and rolls new multi-TF bars continuously in `O(1)` RAM across months of uninterrupted uptime and `2026 -> 2027+` year rollovers.

---

## 2. Full Admin Command Desk (`Port 5059` Control Parity + Cycle-8 Upgrades)

- **Public View (Logged Out)**: Displays ONLY your Default `DELTA` Account (live `1s` prices, KPIs, equity curve, open positions with Shared `SL` / `TP1` / `TP2`, IST daily calendar, and trade ledger).
- **Admin View (After Password Login)**:
  - **Master & Per-Pair Controls**: Pause/Resume Master Engine, Pause/Resume each pair (`XAUTUSD`, `BTCUSD`, `ETHUSD`), toggle the `V3_L2` Live-L2 Co-Execution sleeve globally or per-pair (`PA + V3_L2 HYBRID` vs `PURE PA ONLY`), inspect live post-SL cooldowns & daily SL counters, and clear cooldowns in 1 click.
  - **Multi-Broker Account Management**: Add/Edit/Remove/Test unlimited **Delta Exchange (`DELTA`)**, **PickMyTrade Tradovate (`PICKMYTRADE`)**, **Universal Webhook (`WEBHOOK`)**, **MetaTrader 5 (`MT5_API`)**, and **Direct Tradovate (`TRADOVATE_API`)** accounts.
  - **Independent Per-Delta-Account Leverage & Sizing**: Set `50x`, `100x`, `25x`, `75x`, `200x` (or per-pair overrides) independently per Delta account; choose **Cycle-8 Conviction-Scaled Risk (`RISK_USD` default)**, **Strict Flat Max Risk Cap (`MAX_RISK_USD`)**, or **Fixed Lots (`FIXED_LOT`)**.
  - **Live Position Force-Close, Manual Signal Tester, Inbound Webhook Generator, Telegram Alerts & Exact Strategy Parity Tab**.

---

## 3. Standalone GitHub Creation (Strictly Isolated Inside `Port 5061/`)

Create a brand-new empty repository on GitHub (for example `https://github.com/imranalam89/Port-5061.git`), then run **inside the `Port 5061` folder only** (do not touch any parent or sibling folders):

```powershell
cd "c:\Users\USER\OneDrive\Desktop\Agents Team MT\Port 5061"
git init
git branch -M main
git add .
git status
git commit -m "Port 5061 Cycle-8 Alpha Hybrid 3-Asset Live Multi-Broker Engine"
git remote add origin https://github.com/imranalam89/Port-5061.git
git push -u origin main
```

*(Note: `.gitignore` automatically excludes `.env`, `port5061_runtime_config.json`, `live_journal_port5061.json`, `data/` `.pkl`/`.parquet` caches, and older intermediate research HTMLs so your push is fast, clean, and secret-free.)*

---

## 4. Isolated Hostinger VPS Deployment (Dedicated Port `5061` Only)

- Dedicated Folder: `/var/www/agents_team_5061`
- Dedicated Systemd Service: `agents_team_5061.service`
- Dedicated TCP Port: **`5062` ONLY** *(Chromium/Edge block `5060`/`5061` as VoIP SIP `ERR_UNSAFE_PORT`; Ports `5050`–`5059` remain 100% untouched.)*

SSH into your Hostinger VPS and run:

```bash
mkdir -p /var/www && cd /var/www
git clone https://github.com/imranalam89/Port-5061.git agents_team_5061
cd /var/www/agents_team_5061
cp .env.example .env
nano .env   # Set strong ADMIN_PASSWORD (and optional DELTA_API_KEY / SECRET, or add via Web Admin UI)
chmod +x setup_hostinger_5061.sh
./setup_hostinger_5061.sh
```

### Live HTTP Endpoints on Browser-Safe Port `5062`
- **Live Journal & Multi-Broker Admin Control Desk:** `http://YOUR_VPS_IP:5062/`
- **Gold 1-Year Cycle-8 V3 Backtest Report:** `http://YOUR_VPS_IP:5062/backtest/gold` *(also `/backtest`)*
- **BTC 1-Year Cycle-8 V4 Backtest Report:** `http://YOUR_VPS_IP:5062/backtest/btc`
- **ETH 1-Year Cycle-8 V4 Backtest Report:** `http://YOUR_VPS_IP:5062/backtest/eth`
- **16-Agent + Cycle-8 Architecture Map:** `http://YOUR_VPS_IP:5062/agents`

### Service Management
```bash
systemctl status agents_team_5061
journalctl -u agents_team_5061 -f
cd /var/www/agents_team_5061 && git pull && systemctl restart agents_team_5061
```
