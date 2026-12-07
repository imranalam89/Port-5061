"""Pure-Stdlib Syntax, AST Import Audit, Frozen Cycle-8 ML Models & Asset Integrity Check for Port 5061."""
import ast
import json
import os
import py_compile
import sys

BASE = os.path.dirname(os.path.abspath(__file__))
REQ_FILES = [
    "hostinger_port5061_live.py",
    "live_journal_multibroker.html",
    "agents.html",
    "unified_frozen_models.json",
    "c8_ncp_frozen_models.json",
]

for fn in REQ_FILES:
    p = os.path.join(BASE, fn)
    if not os.path.exists(p):
        print(f"[FAIL] Missing required file: {fn}")
        sys.exit(1)

live_py = os.path.join(BASE, "hostinger_port5061_live.py")
py_compile.compile(live_py, doraise=True)

# Verify 100% Pure Python 3 Standard Library imports (zero numpy/pandas/requests dependency on VPS)
with open(live_py, "r", encoding="utf-8") as f:
    src = f.read()
tree = ast.parse(src, filename="hostinger_port5061_live.py")
stdlib_names = set(getattr(sys, "stdlib_module_names", ()))
non_stdlib = []
for node in ast.walk(tree):
    if isinstance(node, ast.Import):
        for alias in node.names:
            top = alias.name.split(".")[0]
            if stdlib_names and top not in stdlib_names:
                non_stdlib.append(top)
    elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
        top = node.module.split(".")[0]
        if stdlib_names and top not in stdlib_names:
            non_stdlib.append(top)
if non_stdlib:
    print(f"[FAIL] Non-stdlib imports detected in hostinger_port5061_live.py: {sorted(set(non_stdlib))}")
    sys.exit(1)

# Verify frozen Cycle-8 Next-Candle ML models JSON integrity
with open(os.path.join(BASE, "c8_ncp_frozen_models.json"), "r", encoding="utf-8") as f:
    c8_models = json.load(f)
for sym in ("ETHUSD", "XAUTUSD", "BTCUSD"):
    for tf in ("15m", "30m"):
        entry = (c8_models.get("pairs", {}).get(sym, {}) or {}).get(tf, {})
        for tgt in ("y_1bar", "y_3bar"):
            sub = entry.get(tgt, {})
            if not sub or "lr" not in sub or "gb" not in sub or len(sub["gb"]["stumps"]) < 30:
                print(f"[FAIL] Corrupted or incomplete Cycle-8 ML model for {sym} {tf} {tgt}")
                sys.exit(1)

print("[HEALTHCHECK 5061 OK] Syntax, pure-stdlib AST check, Cycle-8 frozen ML models, and HTML/JSON assets verified.")
