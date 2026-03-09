#!/usr/bin/env python3
"""Shared IB connection helper for calendar spread CLI tools.
Reads config.local.json > config.json from the project root."""

import asyncio
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

# Python 3.14+ eventkit compatibility fix
try:
    asyncio.get_running_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

try:
    from ib_insync import (
        IB, Future, Contract, ComboLeg,
        MarketOrder, LimitOrder, StopOrder
    )
except ImportError:
    print("ERROR: ib_insync not installed. Run: pip install ib_insync")
    sys.exit(1)

# ── Config ────────────────────────────────────────────────────────────────────

PROJECT_ROOT = Path(__file__).resolve().parent.parent

def _load_config() -> dict:
    config = {}
    template = PROJECT_ROOT / "config.json"
    try:
        with open(template) as f:
            config = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        pass
    local = PROJECT_ROOT / "config.local.json"
    try:
        with open(local) as f:
            config.update(json.load(f))
    except (FileNotFoundError, json.JSONDecodeError):
        pass
    return config

_config = _load_config()
TWS_HOST = _config.get("tws_host", "127.0.0.1")
TWS_PORT = _config.get("tws_port", 7496)
CLIENT_ID = _config.get("client_id", 10)
CONNECT_TIMEOUT = _config.get("connect_timeout", 10)
DEFAULT_ACCOUNT = _config.get("default_account", "")
BLOCKED_ACCOUNTS = _config.get("blocked_accounts", [])

ORDER_AUDIT_LOG = os.path.expanduser("~/.openclaw/workspace-research/state/order-audit.log")

# ── Contract specs ────────────────────────────────────────────────────────────

CONTRACTS = {
    "CL":  {"exchange": "NYMEX",  "multiplier": 1000, "desc": "WTI Crude Oil"},
    "MCL": {"exchange": "NYMEX",  "multiplier": 100,  "desc": "Micro WTI Crude Oil"},
    "ES":  {"exchange": "CME",    "multiplier": 50,   "desc": "E-mini S&P 500"},
    "MES": {"exchange": "CME",    "multiplier": 5,    "desc": "Micro E-mini S&P 500"},
    "NQ":  {"exchange": "CME",    "multiplier": 20,   "desc": "E-mini Nasdaq 100"},
    "MNQ": {"exchange": "CME",    "multiplier": 2,    "desc": "Micro E-mini Nasdaq 100"},
    "GC":  {"exchange": "COMEX",  "multiplier": 100,  "desc": "Gold"},
    "MGC": {"exchange": "COMEX",  "multiplier": 10,   "desc": "Micro Gold"},
    "SI":  {"exchange": "COMEX",  "multiplier": 5000, "desc": "Silver"},
    "BZ":  {"exchange": "NYMEX",  "multiplier": 1000, "desc": "Brent Crude Oil"},
    "HG":  {"exchange": "COMEX",  "multiplier": 25000, "desc": "Copper"},
}

# ── Connection ────────────────────────────────────────────────────────────────

def connect(host=None, port=None, client_id=None):
    """Synchronous connect to IB."""
    ib = IB()
    ib.RequestTimeout = CONNECT_TIMEOUT
    h = host or TWS_HOST
    p = port or TWS_PORT
    c = client_id or CLIENT_ID
    try:
        ib.connect(h, p, clientId=c)
        return ib
    except Exception as e:
        print(f"✗ Connection failed: {e}")
        print(f"  Host: {h}:{p} clientId={c}")
        print("  Check: TWS running? API enabled? Trusted IP added?")
        sys.exit(1)


def get_account(ib):
    """Return the target account ID. Filters blocked accounts."""
    if DEFAULT_ACCOUNT:
        return DEFAULT_ACCOUNT
    accounts = ib.managedAccounts()
    for a in accounts:
        if a not in BLOCKED_ACCOUNTS and a.startswith('U'):
            return a
    print(f"✗ No valid account found. Available: {accounts}, Blocked: {BLOCKED_ACCOUNTS}")
    sys.exit(1)


def front_month(ib, symbol):
    """Get the front-month futures contract."""
    sym = symbol.upper()
    spec = CONTRACTS.get(sym)
    if not spec:
        print(f"✗ Unknown symbol: {sym}. Available: {', '.join(sorted(CONTRACTS.keys()))}")
        sys.exit(1)
    contract = Future(symbol=sym, exchange=spec["exchange"])
    details = ib.reqContractDetails(contract)
    if not details:
        print(f"✗ No contract details for {sym}")
        sys.exit(1)
    details.sort(key=lambda d: d.contract.lastTradeDateOrContractMonth)
    front = details[0].contract
    ib.qualifyContracts(front)
    return front


def get_contract_by_expiry(ib, symbol, expiry):
    """Get a specific futures contract by expiry (YYYYMM or YYYYMMDD)."""
    sym = symbol.upper()
    spec = CONTRACTS.get(sym)
    if not spec:
        print(f"✗ Unknown symbol: {sym}. Available: {', '.join(sorted(CONTRACTS.keys()))}")
        sys.exit(1)
    contract = Future(symbol=sym, lastTradeDateOrContractMonth=expiry, exchange=spec["exchange"])
    qualified = ib.qualifyContracts(contract)
    if not qualified:
        print(f"✗ Could not qualify {sym} {expiry} on {spec['exchange']}")
        sys.exit(1)
    return contract


def build_spread_contract(ib, symbol, front_expiry, back_expiry):
    """Build a calendar spread BAG contract.
    Returns (spread, front_contract, back_contract).
    """
    sym = symbol.upper()
    spec = CONTRACTS.get(sym)
    if not spec:
        print(f"✗ Unknown symbol: {sym}")
        sys.exit(1)

    front = get_contract_by_expiry(ib, sym, front_expiry)
    back = get_contract_by_expiry(ib, sym, back_expiry)

    spread = Contract()
    spread.symbol = sym
    spread.secType = "BAG"
    spread.currency = "USD"
    spread.exchange = spec["exchange"]
    spread.comboLegs = [
        ComboLeg(conId=front.conId, ratio=1, action="BUY", exchange=spec["exchange"]),
        ComboLeg(conId=back.conId, ratio=1, action="SELL", exchange=spec["exchange"]),
    ]

    return spread, front, back


def get_all_open_orders(ib):
    """Return ALL open orders from ALL clients (mobile, API, TWS)."""
    ib.reqAllOpenOrders()
    ib.sleep(2)
    return [t for t in ib.trades()
            if t.orderStatus.status in ('PreSubmitted', 'Submitted')]


def audit(msg):
    """Append to audit log."""
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    line = f"[{ts}] {msg}\n"
    os.makedirs(os.path.dirname(ORDER_AUDIT_LOG), exist_ok=True)
    with open(ORDER_AUDIT_LOG, "a") as f:
        f.write(line)
