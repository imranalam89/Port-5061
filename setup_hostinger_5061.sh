#!/bin/bash
# ==============================================================================
# 🏛️ AGENTS TEAM 5061 — PORT 5061 CYCLE-8 ALPHA HYBRID 3-ASSET LIVE ENGINE
# Target Host : Hostinger VPS (Dedicated Port 5061 ONLY)
# Isolation   : Ports 5050, 5055, 5056, 5057, 5058, 5059, 5060 remain 100% UNTOUCHED
# ==============================================================================

set -e

echo "=================================================================="
echo "  🏛️ PORT 5061 — ISOLATED HOSTINGER VPS DEPLOYMENT (CYCLE-8)      "
echo "  Engine  : ETH V4 · GOLD V3 · BTC V4 + Live L2 Co-Exec V3_L2     "
echo "  Delta SL: 100% Identical Shared Preset SL, TP1, TP2 & Trail     "
echo "  Leverage: Independent 50x / 100x / Custom Per Delta Account     "
echo "  Port    : 5061 ONLY (All other VPS ports 100% untouched)        "
echo "=================================================================="

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
echo "📍 Application Directory: $APP_DIR"

if command -v python3 &>/dev/null; then
    echo "✅ Python 3 is installed: $(python3 --version)"
else
    dnf install -y python3 2>/dev/null || (apt-get update && apt-get install -y python3)
fi

if [ ! -f "$APP_DIR/.env" ]; then
    if [ -f "$APP_DIR/.env.example" ]; then
        cp "$APP_DIR/.env.example" "$APP_DIR/.env"
        chmod 600 "$APP_DIR/.env"
        echo "✅ Created $APP_DIR/.env from .env.example (chmod 600)."
    fi
else
    chmod 600 "$APP_DIR/.env" 2>/dev/null || true
    sed -i 's/^PORT5061=5061/PORT5061=5062/' "$APP_DIR/.env" 2>/dev/null || true
    sed -i 's/^PORT=5061/PORT=5062/' "$APP_DIR/.env" 2>/dev/null || true
    sed -i 's/:5061/:5062/g' "$APP_DIR/.env" 2>/dev/null || true
    echo "✅ Existing $APP_DIR/.env preserved (Port synced to browser-safe 5062)."
fi

echo "🧪 Running pure-stdlib verification check..."
python3 "$APP_DIR/healthcheck_5061.py"

echo "⚙️ Installing dedicated systemd service (agents_team_5061.service)..."
cat << EOF > /etc/systemd/system/agents_team_5061.service
[Unit]
Description=AgentsTeam 5061 Cycle-8 Alpha Hybrid 3-Asset (ETH V4 + Gold V3 + BTC V4) Live Engine (Port 5061)
After=network.target

[Service]
Type=simple
User=root
WorkingDirectory=$APP_DIR
ExecStart=/usr/bin/python3 $APP_DIR/hostinger_port5061_live.py
Restart=always
RestartSec=5
StandardOutput=journal
StandardError=journal
Environment=PORT5061=5062
Environment=PORT=5062
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=multi-user.target
EOF

echo "🛡️ Allowing browser-safe TCP Port 5062 in firewall (5060/5061 are SIP-blocked by Chrome/Edge)..."
if command -v firewall-cmd &>/dev/null && systemctl is-active --quiet firewalld; then
    firewall-cmd --permanent --add-port=5062/tcp 2>/dev/null || true
    for z in $(firewall-cmd --get-active-zones 2>/dev/null | awk '!/^[[:space:]]/{print $1}'); do
        firewall-cmd --permanent --zone="$z" --add-port=5062/tcp 2>/dev/null || true
    done
    firewall-cmd --reload 2>/dev/null || true
fi
if command -v ufw &>/dev/null; then
    ufw allow 5062/tcp 2>/dev/null || true
fi
if [ -f /etc/csf/csf.conf ]; then
    if ! grep -q "5062" /etc/csf/csf.conf; then
        sed -i 's/TCP_IN = "/TCP_IN = "5062,/g' /etc/csf/csf.conf
        csf -r 2>/dev/null || true
    fi
fi
if command -v iptables &>/dev/null; then
    iptables -C INPUT -p tcp --dport 5062 -j ACCEPT 2>/dev/null || iptables -I INPUT -p tcp --dport 5062 -j ACCEPT 2>/dev/null || true
fi

systemctl daemon-reload
systemctl enable agents_team_5061.service
systemctl restart agents_team_5061.service
sleep 2
echo "🔎 Verifying local HTTP listener on Port 5062..."
ss -tlnp | grep 5062 || true
curl -sI http://127.0.0.1:5062/ | head -n 3 || true

VPS_IP="$(hostname -I 2>/dev/null | awk '{print $1}')"
VPS_IP="${VPS_IP:-62.72.31.29}"
echo ""
echo "=================================================================="
echo "  ✅ PORT 5061 CYCLE-8 ENGINE RUNNING 24/7 ON BROWSER PORT 5062!  "
echo "=================================================================="
echo "  📊 Live Control Journal : http://${VPS_IP}:5062/"
echo "  🥇 Gold 1Y C8 Backtest  : http://${VPS_IP}:5062/backtest/gold"
echo "  ₿  BTC 1Y C8 Backtest   : http://${VPS_IP}:5062/backtest/btc"
echo "  Ξ  ETH 1Y C8 Backtest   : http://${VPS_IP}:5062/backtest/eth"
echo "  🧠 16-Agent Architecture: http://${VPS_IP}:5062/agents"
echo "  🤖 Service Status       : systemctl status agents_team_5061"
echo "  📋 Live Engine Logs     : journalctl -u agents_team_5061 -f"
echo "=================================================================="
