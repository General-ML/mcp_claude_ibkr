"""
IBKR MCP Server - Interactive Brokers TWS MCP Integration
=========================================================
MCP server that connects to IB TWS via ib_insync and exposes
trading tools for use with Claude (Cowork / Claude Code / etc.)

Orders require a two-step flow:
  1. ib_prepare_order  → validates & returns order details for review
  2. ib_submit_order   → submits a previously prepared order (needs confirmation token)

Connection: Local TWS on 127.0.0.1:7496 (live) or 7497 (paper)
"""

import json
import secrets
import math
import time
import logging
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Optional, List, Dict, Any

from mcp.server.fastmcp import FastMCP
from pydantic import BaseModel, Field, ConfigDict, field_validator
from ib_insync import (
    IB, Stock, Forex, Option, Future, Contract, ComboLeg,
    MarketOrder, LimitOrder, StopOrder, StopLimitOrder,
    ExecutionFilter, ScannerSubscription, TagValue, util
)

logger = logging.getLogger("ibkr_mcp")

# ─── Configuration ────────────────────────────────────────────────────────────

def _load_config() -> dict:
    """Load config — config.local.json (gitignored, secrets) overrides config.json (template)."""
    base_dir = Path(__file__).parent
    config = {}
    # Load template defaults first
    template_path = base_dir / "config.json"
    try:
        with open(template_path) as f:
            config = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        pass
    # Override with local config (gitignored — contains real IPs, accounts, etc.)
    local_path = base_dir / "config.local.json"
    try:
        with open(local_path) as f:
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

# ─── Pending orders store (for confirmation flow) ─────────────────────────────

_pending_orders: Dict[str, Dict[str, Any]] = {}
_PENDING_TTL = _config.get("pending_order_ttl_seconds", 300)


# ─── IB Connection Management ─────────────────────────────────────────────────

_ib: Optional[IB] = None


async def _get_ib() -> IB:
    """Get or create IB connection. Filters blocked accounts on connect."""
    global _ib
    if _ib is None or not _ib.isConnected():
        _ib = IB()
        await _ib.connectAsync(TWS_HOST, TWS_PORT, clientId=CLIENT_ID, timeout=CONNECT_TIMEOUT)
    return _ib


def _get_account() -> str:
    """Get the default trading account. Returns DEFAULT_ACCOUNT from config,
    or falls back to first non-blocked managed account."""
    if DEFAULT_ACCOUNT:
        return DEFAULT_ACCOUNT
    if _ib and _ib.isConnected():
        for acct in _ib.managedAccounts():
            if acct not in BLOCKED_ACCOUNTS:
                return acct
    return ""


def _set_order_account(order) -> None:
    """Set the account on an order object. Required for multi-account setups."""
    account = _get_account()
    if account:
        order.account = account


def _safe_disconnect():
    """Safely disconnect IB."""
    global _ib
    if _ib and _ib.isConnected():
        _ib.disconnect()
    _ib = None


@asynccontextmanager
async def app_lifespan(app):
    """Manage IB connection lifecycle."""
    try:
        yield {}
    finally:
        _safe_disconnect()


# ─── Initialize MCP Server ────────────────────────────────────────────────────

mcp = FastMCP("ibkr_mcp", lifespan=app_lifespan)


# ─── Helper Functions ─────────────────────────────────────────────────────────

def _format_currency(value: float, currency: str = "USD") -> str:
    """Format monetary values."""
    return f"{value:,.2f} {currency}"


def _contract_from_params(
    symbol: str,
    sec_type: str = "STK",
    exchange: str = "SMART",
    currency: str = "USD",
    expiry: Optional[str] = None,
    strike: Optional[float] = None,
    right: Optional[str] = None,
) -> Contract:
    """Create an IB Contract from parameters."""
    if sec_type == "STK":
        return Stock(symbol, exchange, currency)
    elif sec_type == "FX":
        return Forex(symbol)
    elif sec_type == "OPT":
        return Option(symbol, expiry or "", strike or 0, right or "C", exchange, currency=currency)
    elif sec_type == "FUT":
        return Future(symbol, expiry or "", exchange, currency=currency)
    else:
        c = Contract()
        c.symbol = symbol
        c.secType = sec_type
        c.exchange = exchange
        c.currency = currency
        return c


def _generate_confirmation_token(order_details: dict) -> str:
    """Generate a cryptographically random token for order confirmation."""
    return secrets.token_hex(16)


def _cleanup_expired_pending():
    """Remove expired pending orders."""
    now = time.time()
    expired = [k for k, v in _pending_orders.items() if now - v["created_at"] > _PENDING_TTL]
    for k in expired:
        del _pending_orders[k]


def _format_account_value(tag: str, value: str, currency: str) -> str:
    """Format a single account value for display."""
    try:
        num = float(value)
        return f"{tag}: {_format_currency(num, currency)}"
    except (ValueError, TypeError):
        return f"{tag}: {value} {currency}"


def _safe_float(val, default: str = "N/A", fmt: str = ",.2f") -> str:
    """Safely format a float value, handling NaN, None, and invalid values."""
    if val is None:
        return default
    try:
        if math.isnan(val):
            return default
        return f"{val:{fmt}}"
    except (TypeError, ValueError):
        return default


def _safe_int(val, default: str = "N/A") -> str:
    """Safely format an integer value, handling NaN and None."""
    if val is None:
        return default
    try:
        if math.isnan(val):
            return default
        return f"{val:,.0f}"
    except (TypeError, ValueError):
        return default


def _format_margin_value(val) -> str:
    """Format a margin/monetary value from IB what-if responses."""
    try:
        v = float(val)
        return f"{v:,.2f}"
    except (ValueError, TypeError):
        return str(val) if val else "N/A"


def _format_contract_display(contract) -> str:
    """Format a contract for human-readable display."""
    info = contract.symbol
    if contract.secType == "OPT":
        info += f" {contract.lastTradeDateOrContractMonth} {contract.strike}{contract.right}"
    elif contract.secType == "FUT":
        info += f" {contract.lastTradeDateOrContractMonth}"
    return info


def _safe_greek(val) -> str:
    """Format a Greek value, handling None and NaN correctly."""
    if val is None:
        return None
    try:
        if math.isnan(val):
            return None
        return f"{val:.4f}"
    except (TypeError, ValueError):
        return None


# ─── Input Models ─────────────────────────────────────────────────────────────

class AccountSummaryInput(BaseModel):
    """Input for account summary."""
    model_config = ConfigDict(extra="forbid")
    tags: Optional[List[str]] = Field(
        default=None,
        description="Specific tags to retrieve. If empty, returns all. "
                    "Common tags: NetLiquidation, TotalCashValue, GrossPositionValue, "
                    "BuyingPower, AvailableFunds, MaintMarginReq, ExcessLiquidity"
    )


class PositionsInput(BaseModel):
    """Input for positions query."""
    model_config = ConfigDict(extra="forbid")
    symbol_filter: Optional[str] = Field(
        default=None,
        description="Filter positions by symbol (case-insensitive substring match)"
    )


class MarketDataInput(BaseModel):
    """Input for real-time market data snapshot."""
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(..., description="Ticker symbol (e.g. AAPL, EURUSD, SPY)", min_length=1, max_length=20)
    sec_type: str = Field(default="STK", description="Security type: STK, FX, OPT, FUT")
    exchange: str = Field(default="SMART", description="Exchange (default SMART for US stocks)")
    currency: str = Field(default="USD", description="Currency (default USD)")
    expiry: Optional[str] = Field(default=None, description="Expiry date YYYYMMDD (required for OPT/FUT, e.g. '20260220')")
    strike: Optional[float] = Field(default=None, description="Strike price (required for OPT, e.g. 50)")
    right: Optional[str] = Field(default=None, description="Option right: 'C' for call, 'P' for put (required for OPT)")


class HistoricalDataInput(BaseModel):
    """Input for historical data."""
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(..., description="Ticker symbol", min_length=1, max_length=20)
    sec_type: str = Field(default="STK", description="Security type: STK, FX, OPT, FUT")
    exchange: str = Field(default="SMART", description="Exchange")
    currency: str = Field(default="USD", description="Currency")
    duration: str = Field(
        default="30 D",
        description="Duration string: e.g. '30 D', '6 M', '1 Y', '3600 S'"
    )
    bar_size: str = Field(
        default="1 day",
        description="Bar size: '1 secs','5 secs','1 min','5 mins','15 mins','30 mins','1 hour','4 hours','1 day','1 week','1 month'"
    )
    what_to_show: str = Field(
        default="TRADES",
        description="Data type: TRADES, MIDPOINT, BID, ASK, ADJUSTED_LAST, HISTORICAL_VOLATILITY, OPTION_IMPLIED_VOLATILITY"
    )
    use_rth: bool = Field(default=True, description="Regular trading hours only")


class OrderType(str, Enum):
    MARKET = "MKT"
    LIMIT = "LMT"
    STOP = "STP"
    STOP_LIMIT = "STP_LMT"


class OrderAction(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class PrepareOrderInput(BaseModel):
    """Input for preparing an order (step 1 of 2)."""
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(..., description="Ticker symbol", min_length=1, max_length=20)
    sec_type: str = Field(default="STK", description="Security type: STK, FX, OPT, FUT")
    exchange: str = Field(default="SMART", description="Exchange")
    currency: str = Field(default="USD", description="Currency")
    action: OrderAction = Field(..., description="BUY or SELL")
    quantity: float = Field(..., description="Number of shares/contracts", gt=0)
    order_type: OrderType = Field(..., description="Order type: MKT, LMT, STP, STP_LMT")
    limit_price: Optional[float] = Field(default=None, description="Limit price (required for LMT and STP_LMT)")
    stop_price: Optional[float] = Field(default=None, description="Stop price (required for STP and STP_LMT)")
    # Options-specific
    expiry: Optional[str] = Field(default=None, description="Expiry date YYYYMMDD (for OPT/FUT)")
    strike: Optional[float] = Field(default=None, description="Strike price (for OPT)")
    right: Optional[str] = Field(default=None, description="C or P (for OPT)")
    tif: str = Field(default="DAY", description="Time in force: DAY, GTC, IOC, GTD")
    outside_rth: bool = Field(default=False, description="Allow execution outside regular trading hours")

    @field_validator("limit_price")
    @classmethod
    def validate_limit(cls, v: Optional[float], info) -> Optional[float]:
        order_type = info.data.get("order_type")
        if order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and v is None:
            raise ValueError(f"limit_price is required for {order_type} orders")
        return v

    @field_validator("stop_price")
    @classmethod
    def validate_stop(cls, v: Optional[float], info) -> Optional[float]:
        order_type = info.data.get("order_type")
        if order_type in (OrderType.STOP, OrderType.STOP_LIMIT) and v is None:
            raise ValueError(f"stop_price is required for {order_type} orders")
        return v


class SubmitOrderInput(BaseModel):
    """Input for submitting a prepared order (step 2 of 2)."""
    model_config = ConfigDict(extra="forbid")
    confirmation_token: str = Field(
        ...,
        description="The confirmation token received from ib_prepare_order. "
                    "Present this to the user and only submit after explicit confirmation.",
        min_length=1,
        max_length=64,
    )


class CancelOrderInput(BaseModel):
    """Input for cancelling an active order."""
    model_config = ConfigDict(extra="forbid")
    order_id: int = Field(..., description="The IB order ID to cancel")


class OpenOrdersInput(BaseModel):
    """Input for listing open orders."""
    model_config = ConfigDict(extra="forbid")
    symbol_filter: Optional[str] = Field(
        default=None,
        description="Filter by symbol (case-insensitive substring match)"
    )


class ContractDetailsInput(BaseModel):
    """Input for contract details lookup."""
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(..., description="Ticker symbol", min_length=1, max_length=20)
    sec_type: str = Field(default="STK", description="Security type: STK, FX, OPT, FUT")
    exchange: str = Field(default="SMART", description="Exchange")
    currency: str = Field(default="USD", description="Currency")
    expiry: Optional[str] = Field(default=None, description="Expiry YYYYMMDD (for OPT/FUT)")
    strike: Optional[float] = Field(default=None, description="Strike (for OPT)")
    right: Optional[str] = Field(default=None, description="C or P (for OPT)")


class OptionChainInput(BaseModel):
    """Input for option chain lookup."""
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(..., description="Underlying ticker symbol", min_length=1, max_length=20)
    exchange: str = Field(default="SMART", description="Exchange")


class ExecutionsInput(BaseModel):
    """Input for executions query."""
    model_config = ConfigDict(extra="forbid")
    since_days: int = Field(
        default=0,
        description="How many days back to fetch executions. "
                    "0 = today only (default), max 7. "
                    "Note: IB Gateway supports only today; TWS supports up to 7 days "
                    "(requires Trade Log setting in TWS).",
        ge=0,
        le=7,
    )
    symbol_filter: Optional[str] = Field(
        default=None,
        description="Filter executions by symbol (case-insensitive substring match)"
    )
    client_id_filter: Optional[int] = Field(
        default=None,
        description="Filter executions by client ID"
    )


class ScannerInput(BaseModel):
    """Input for market scanner."""
    model_config = ConfigDict(extra="forbid")
    scan_code: str = Field(
        ...,
        description="Scanner code: TOP_PERC_GAIN, TOP_PERC_LOSE, MOST_ACTIVE, "
                    "HOT_BY_VOLUME, TOP_TRADE_COUNT, TOP_PRICE_RANGE, "
                    "HIGH_OPT_VOLUME_PUT_CALL_RATIO, HOT_BY_OPT_VOLUME, "
                    "TOP_VOLUME_RATE, TOP_OPEN_PERC_GAIN, TOP_OPEN_PERC_LOSE, "
                    "HIGH_OPEN_GAP, LOW_OPEN_GAP, SCAN_socialSentiment_net"
    )
    instrument: str = Field(
        default="STK",
        description="Instrument type: STK, FUT, IND"
    )
    location_code: str = Field(
        default="STK.US.MAJOR",
        description="Location code: STK.US.MAJOR, STK.US, STK.US.MINOR, STK.EU, "
                    "STK.AMEX, STK.NYSE, STK.NASDAQ.NMS, FUT.US, IND.US"
    )
    number_of_rows: int = Field(
        default=20,
        description="Number of results to return (max 50)",
        ge=1,
        le=50,
    )
    above_price: Optional[float] = Field(
        default=None,
        description="Minimum price filter"
    )
    below_price: Optional[float] = Field(
        default=None,
        description="Maximum price filter"
    )
    above_volume: Optional[int] = Field(
        default=None,
        description="Minimum average daily volume filter"
    )
    market_cap_above: Optional[float] = Field(
        default=None,
        description="Minimum market cap filter (in USD, e.g. 1e9 for $1B)"
    )
    market_cap_below: Optional[float] = Field(
        default=None,
        description="Maximum market cap filter (in USD)"
    )


class PnLInput(BaseModel):
    """Input for daily P&L query."""
    model_config = ConfigDict(extra="forbid")


class FundamentalDataInput(BaseModel):
    """Input for fundamental data query."""
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(..., description="Ticker symbol (e.g. AAPL, MSFT)", min_length=1, max_length=20)
    sec_type: str = Field(default="STK", description="Security type (default STK)")
    exchange: str = Field(default="SMART", description="Exchange (default SMART)")
    currency: str = Field(default="USD", description="Currency (default USD)")


class MarginImpactInput(BaseModel):
    """Input for margin impact analysis (what-if order)."""
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(..., description="Ticker symbol", min_length=1, max_length=20)
    sec_type: str = Field(default="STK", description="Security type: STK, FX, OPT, FUT")
    exchange: str = Field(default="SMART", description="Exchange")
    currency: str = Field(default="USD", description="Currency")
    action: OrderAction = Field(..., description="BUY or SELL")
    quantity: float = Field(..., description="Number of shares/contracts", gt=0)
    order_type: str = Field(default="MKT", description="Order type: MKT or LMT")
    limit_price: Optional[float] = Field(default=None, description="Limit price (required for LMT orders)")
    expiry: Optional[str] = Field(default=None, description="Expiry date YYYYMMDD (required for OPT/FUT)")
    strike: Optional[float] = Field(default=None, description="Strike price (required for OPT)")
    right: Optional[str] = Field(default=None, description="Option right: C or P (required for OPT)")


# ─── Tools ────────────────────────────────────────────────────────────────────

# === ACCOUNT & PORTFOLIO ===

@mcp.tool(
    name="ib_account_summary",
    annotations={
        "title": "IB Account Summary",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_account_summary(params: AccountSummaryInput) -> str:
    """Get account summary including net liquidation, cash, margin, buying power, etc.

    Returns key account metrics. Use specific tags to filter, or leave empty for full summary.
    Common tags: NetLiquidation, TotalCashValue, GrossPositionValue, BuyingPower,
    AvailableFunds, MaintMarginReq, ExcessLiquidity, UnrealizedPnL, RealizedPnL.

    Returns:
        str: Formatted account summary with requested financial metrics.
    """
    try:
        ib = await _get_ib()

        # accountValues() reads auto-populated cache (no event loop conflict)
        summary = ib.accountValues()
        if not summary:
            return "No account summary data available. Ensure TWS is connected and logged in."

        # Filter by tags if specified
        if params.tags:
            tag_set = {t.lower() for t in params.tags}
            summary = [s for s in summary if s.tag.lower() in tag_set]
        else:
            # Default: show most useful tags
            default_tags = {
                "netliquidation", "totalcashvalue", "grosspositionvalue",
                "buyingpower", "availablefunds", "maintmarginreq",
                "excessliquidity", "unrealizedpnl", "realizedpnl",
            }
            summary = [s for s in summary if s.tag.lower() in default_tags]

        if not summary:
            return "No matching account data found for the specified tags."

        # Group by account
        accounts: Dict[str, List] = {}
        for item in summary:
            accounts.setdefault(item.account, []).append(item)

        lines = ["# Account Summary", ""]
        for account, items in accounts.items():
            lines.append(f"## Account: {account}")
            lines.append("")
            for item in sorted(items, key=lambda x: x.tag):
                lines.append(_format_account_value(item.tag, item.value, item.currency))
            lines.append("")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting account summary")
        return f"Error getting account summary: {e}"


@mcp.tool(
    name="ib_positions",
    annotations={
        "title": "IB Portfolio Positions",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_positions(params: PositionsInput) -> str:
    """Get all current portfolio positions with P&L.

    Returns position details including symbol, quantity, average cost, market value,
    and unrealized P&L for each position.

    Args:
        params: Optional symbol filter for narrowing results.

    Returns:
        str: Formatted list of portfolio positions with P&L metrics.
    """
    try:
        ib = await _get_ib()

        # reqPositionsAsync is reliable async — always works
        positions = await ib.reqPositionsAsync()
        if not positions:
            return "No positions found."

        # Try portfolio cache for market value enrichment (may be populated from connection)
        portfolio_map: Dict[int, Any] = {}
        for item in ib.portfolio():
            portfolio_map[item.contract.conId] = item

        # Filter
        if params.symbol_filter:
            flt = params.symbol_filter.upper()
            positions = [p for p in positions if flt in p.contract.symbol.upper()]

        if not positions:
            return f"No positions matching '{params.symbol_filter}'."

        # Build conId → set of clientIds from available executions
        client_ids_by_con: Dict[int, set] = {}
        fills = await ib.reqExecutionsAsync()
        for fill in fills:
            con_id = fill.contract.conId
            client_id = fill.execution.clientId
            client_ids_by_con.setdefault(con_id, set()).add(client_id)

        lines = ["# Portfolio Positions", ""]

        total_market_value = 0.0
        total_unrealized_pnl = 0.0
        has_market_data = False

        for p in sorted(positions, key=lambda x: x.contract.symbol):
            c = p.contract
            symbol_info = _format_contract_display(c)

            lines.append(f"## {symbol_info} ({c.secType})")
            lines.append(f"Position: {p.position:,.0f} | Avg cost: {_format_currency(p.avgCost, c.currency)}")

            # Enrich with market data from portfolio cache if available
            pf = portfolio_map.get(c.conId)
            if pf:
                has_market_data = True
                lines.append(
                    f"Market price: {pf.marketPrice:,.2f} | "
                    f"Market value: {_format_currency(pf.marketValue, c.currency)}"
                )
                lines.append(
                    f"Unrealized P&L: {pf.unrealizedPNL:+,.2f} {c.currency} | "
                    f"Realized P&L: {pf.realizedPNL:+,.2f} {c.currency}"
                )
                total_market_value += pf.marketValue
                total_unrealized_pnl += pf.unrealizedPNL

            cids = client_ids_by_con.get(c.conId)
            if cids:
                lines.append(f"Client IDs (today's executions): {', '.join(str(i) for i in sorted(cids))}")

            lines.append("")

        if has_market_data:
            lines.append("---")
            lines.append(f"**Total market value: {_format_currency(total_market_value)}**")
            lines.append(f"**Total unrealized P&L: {total_unrealized_pnl:+,.2f} USD**")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting positions")
        return f"Error getting positions: {e}"


@mcp.tool(
    name="ib_pnl",
    annotations={
        "title": "IB Daily P&L",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_pnl(params: PnLInput) -> str:
    """Get daily P&L summary for the account.

    Returns daily realized and unrealized P&L. Useful for tracking
    intraday performance.

    Returns:
        str: Formatted daily P&L with unrealized and realized components.
    """
    pnl = None
    try:
        ib = await _get_ib()
        accounts = ib.managedAccounts()
        if not accounts:
            return "No managed accounts found."

        # Use default account resolution (respects blocked accounts)
        account = _get_account()
        if not account:
            account = accounts[0]
        pnl = ib.reqPnL(account, "")
        await asyncio.sleep(1)

        def _fmt(val) -> str:
            if val is None:
                return "N/A"
            try:
                if math.isnan(val):
                    return "N/A"
            except TypeError:
                return "N/A"
            return f"{val:+,.2f} USD"

        lines = [
            "# Daily P&L",
            "",
            f"Account: {account}",
            f"Daily P&L: {_fmt(pnl.dailyPnL)}",
            f"Unrealized P&L: {_fmt(pnl.unrealizedPnL)}",
            f"Realized P&L: {_fmt(pnl.realizedPnL)}",
        ]

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting P&L")
        return f"Error getting P&L: {e}"
    finally:
        if pnl is not None:
            try:
                ib.cancelPnL(pnl)
            except Exception:
                pass


@mcp.tool(
    name="ib_fundamental_data",
    annotations={
        "title": "IB Fundamental Data",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def ib_fundamental_data(params: FundamentalDataInput) -> str:
    """Get fundamental data for a stock (P/E, EPS, market cap, dividends, 52-week range).

    Uses real-time fundamental ratios from IB market data. Best for stocks (STK).

    Args:
        params: Symbol and contract parameters.

    Returns:
        str: Formatted fundamental ratios, price range, and dividend info.
    """
    ticker = None
    try:
        ib = await _get_ib()
        contract = _contract_from_params(
            params.symbol, params.sec_type, params.exchange, params.currency
        )
        await ib.qualifyContractsAsync(contract)

        # Request fundamental ratios (258) and dividends (59)
        ticker = ib.reqMktData(contract, genericTickList="258,59")
        await asyncio.sleep(2)

        lines = [f"# Fundamentals: {params.symbol}", ""]

        # Key ratios from fundamentalRatios (tick 258)
        ratios = ticker.fundamentalRatios
        if ratios:
            lines.append("## Key Ratios")

            def _r(attr: str, label: str, fmt: str = ",.2f", suffix: str = "") -> Optional[str]:
                val = getattr(ratios, attr, None)
                if val is None or val == -1.0:
                    return None
                try:
                    return f"{label}: {val:{fmt}}{suffix}"
                except (ValueError, TypeError):
                    return f"{label}: {val}{suffix}"

            ratio_lines = [
                _r("MKTCAP", "Market Cap", ",.2f", "M"),
                _r("PEEXCLXOR", "P/E Ratio"),
                _r("TTMEPSXCLX", "EPS (TTM)"),
                _r("YIELD", "Dividend Yield", ".2f", "%"),
                _r("PRICE2BK", "Price/Book"),
                _r("TTMREV", "Revenue (TTM)", ",.2f", "M"),
                _r("TTMROEPCT", "ROE (TTM)", ".2f", "%"),
                _r("DEBT2EQUITY", "Debt/Equity"),
                _r("TTMPR2REV", "Price/Revenue (TTM)"),
                _r("TTMPRCFPS", "Price/Cash Flow"),
            ]
            for line in ratio_lines:
                if line:
                    lines.append(line)
            lines.append("")

            # 52-week range and avg volume from fundamentalRatios
            lines.append("## Price Range")
            lines.append(_r("NHIG", "52-Week High") or "52-Week High: N/A")
            lines.append(_r("NLOW", "52-Week Low") or "52-Week Low: N/A")
            lines.append(_r("APTS5DAVG", "Avg Volume (5D)", ",.0f") or "Avg Volume: N/A")
            lines.append("")
        else:
            lines.append("*Fundamental ratios not available (may require market data subscription)*")
            lines.append("")

        # Dividends (tick 59)
        lines.append("## Dividends")
        divs = ticker.dividends
        if divs:
            lines.append(f"Past 12M Dividends: {divs.past12Months}" if divs.past12Months else "Past 12M: N/A")
            if divs.nextAmount:
                next_date = divs.nextDate if divs.nextDate else "TBD"
                lines.append(f"Next Dividend: {divs.nextAmount} on {next_date}")
        else:
            lines.append("Dividend data not available")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting fundamental data for %s", params.symbol)
        return f"Error getting fundamental data for {params.symbol}: {e}"
    finally:
        if ticker is not None:
            try:
                ib.cancelMktData(ticker.contract)
            except Exception:
                pass


@mcp.tool(
    name="ib_margin_impact",
    annotations={
        "title": "IB Margin Impact",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_margin_impact(params: MarginImpactInput) -> str:
    """Estimate margin impact of a hypothetical order WITHOUT submitting it.

    Uses IB's what-if order to show initial/maintenance margin changes
    and commission estimates. Nothing is actually submitted.

    Args:
        params: Symbol, action, quantity, and order type for the hypothetical order.

    Returns:
        str: Margin requirements before/after and commission estimate.
    """
    try:
        ib = await _get_ib()
        contract = _contract_from_params(
            params.symbol, params.sec_type, params.exchange, params.currency,
            params.expiry, params.strike, params.right,
        )
        await ib.qualifyContractsAsync(contract)

        # Build order
        if params.order_type == "LMT":
            if params.limit_price is None:
                return "Error: limit_price is required for LMT orders."
            order = LimitOrder(params.action.value, params.quantity, params.limit_price)
        else:
            order = MarketOrder(params.action.value, params.quantity)

        _set_order_account(order)

        # What-if — does NOT submit the order
        state = await ib.whatIfOrderAsync(contract, order)

        if not state:
            return f"No margin data returned for {params.symbol}. Check contract and permissions."

        _m = _format_margin_value

        # Build display name with option details
        symbol_display = params.symbol
        if params.sec_type == "OPT" and params.expiry:
            symbol_display += f" {params.expiry} {params.strike}{params.right}"
        elif params.sec_type == "FUT" and params.expiry:
            symbol_display += f" {params.expiry}"

        lines = [
            f"# Margin Impact: {params.action.value} {params.quantity:,.0f} {symbol_display}",
            "",
            "## Margin Requirements",
            "",
            "| | Before | After | Change |",
            "|--|--------|-------|--------|",
            f"| Initial Margin | {_m(state.initMarginBefore)} | {_m(state.initMarginAfter)} | {_m(state.initMarginChange)} |",
            f"| Maint. Margin | {_m(state.maintMarginBefore)} | {_m(state.maintMarginAfter)} | {_m(state.maintMarginChange)} |",
            f"| Equity w/ Loan | {_m(state.equityWithLoanBefore)} | {_m(state.equityWithLoanAfter)} | {_m(state.equityWithLoanChange)} |",
            "",
            "## Commission Estimate",
        ]

        try:
            comm = float(state.commission)
            min_comm = float(state.minCommission)
            max_comm = float(state.maxCommission)

            if comm < 1e9:
                lines.append(f"Estimated: {_format_currency(comm)}")
            if min_comm < 1e9 and max_comm < 1e9:
                lines.append(f"Range: {min_comm:,.2f} – {max_comm:,.2f} USD")
        except (ValueError, TypeError):
            lines.append("Commission: N/A")

        if state.warningText:
            lines.extend(["", f"**Warning:** {state.warningText}"])

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting margin impact for %s", params.symbol)
        return f"Error getting margin impact for {params.symbol}: {e}"


# === MARKET DATA ===

@mcp.tool(
    name="ib_market_data",
    annotations={
        "title": "IB Market Data Snapshot",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": False,
        "openWorldHint": True,
    },
)
async def ib_market_data(params: MarketDataInput) -> str:
    """Get a real-time market data snapshot for a given symbol.

    Returns current bid/ask, last price, volume, high/low, and other tick data.
    For options, also returns Greeks (IV, delta, gamma, theta, vega).

    Supports stocks, forex, options, and futures. For options, provide
    sec_type="OPT" with expiry, strike, and right parameters.

    Example option query: symbol="XLE", sec_type="OPT", expiry="20260220",
    strike=50, right="P"

    Args:
        params: Symbol and contract parameters.

    Returns:
        str: Formatted market data snapshot with current prices and volume.
    """
    try:
        ib = await _get_ib()
        contract = _contract_from_params(
            params.symbol, params.sec_type, params.exchange, params.currency,
            params.expiry, params.strike, params.right,
        )
        await ib.qualifyContractsAsync(contract)

        # reqTickersAsync handles snapshot lifecycle automatically (await + cleanup)
        tickers = await ib.reqTickersAsync(contract)
        ticker = tickers[0]

        def _tv(val) -> str:
            """Format tick value — handle NaN and IB's -1.0 sentinel."""
            if val is None:
                return "N/A"
            try:
                if math.isnan(val) or val <= 0:
                    return "N/A"
            except TypeError:
                return "N/A"
            return f"{val:,.2f}"

        def _tv_int(val) -> str:
            if val is None:
                return "N/A"
            try:
                if math.isnan(val) or val < 0:
                    return "N/A"
            except TypeError:
                return "N/A"
            return f"{val:,.0f}"

        # Build title
        title = params.symbol
        if params.sec_type == "OPT" and params.expiry:
            title += f" {params.expiry} {params.strike}{params.right}"

        lines = [
            f"# Market Data: {title}",
            "",
            f"Last: {_tv(ticker.last)}",
            f"Bid: {_tv(ticker.bid)} x {_tv_int(ticker.bidSize)}",
            f"Ask: {_tv(ticker.ask)} x {_tv_int(ticker.askSize)}",
            f"High: {_tv(ticker.high)}",
            f"Low: {_tv(ticker.low)}",
            f"Open: {_tv(ticker.open)}",
            f"Close: {_tv(ticker.close)}",
            f"Volume: {_tv_int(ticker.volume)}",
        ]

        # Add Greeks for options
        if params.sec_type == "OPT":
            greeks = ticker.modelGreeks or ticker.lastGreeks
            if greeks:
                lines.extend(["", "## Greeks"])
                for label, val in [
                    ("IV", greeks.impliedVol),
                    ("Delta", greeks.delta),
                    ("Gamma", greeks.gamma),
                    ("Theta", greeks.theta),
                    ("Vega", greeks.vega),
                ]:
                    formatted = _safe_greek(val)
                    lines.append(f"{label}: {formatted}" if formatted else f"{label}: N/A")
            else:
                lines.extend(["", "Greeks: not available (market may be closed)"])

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting market data for %s", params.symbol)
        return f"Error getting market data for {params.symbol}: {e}"


@mcp.tool(
    name="ib_historical_data",
    annotations={
        "title": "IB Historical Data",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def ib_historical_data(params: HistoricalDataInput) -> str:
    """Get historical OHLCV bars for a symbol.

    Returns historical price data as OHLCV bars. Useful for analysis, charting,
    and strategy evaluation.

    Args:
        params: Symbol, duration, bar size, and data type parameters.

    Returns:
        str: JSON array of historical bars with date, open, high, low, close, volume.
    """
    try:
        ib = await _get_ib()
        contract = _contract_from_params(
            params.symbol, params.sec_type, params.exchange, params.currency
        )
        await ib.qualifyContractsAsync(contract)

        bars = await ib.reqHistoricalDataAsync(
            contract,
            endDateTime="",
            durationStr=params.duration,
            barSizeSetting=params.bar_size,
            whatToShow=params.what_to_show,
            useRTH=params.use_rth,
            formatDate=1,
        )

        if not bars:
            return f"No historical data returned for {params.symbol}."

        # Convert to list of dicts
        data = []
        for bar in bars:
            data.append({
                "date": str(bar.date),
                "open": bar.open,
                "high": bar.high,
                "low": bar.low,
                "close": bar.close,
                "volume": int(bar.volume) if bar.volume is not None and not math.isnan(bar.volume) else 0,
                "average": bar.average if hasattr(bar, "average") and bar.average is not None and not math.isnan(bar.average) else None,
                "barCount": bar.barCount if hasattr(bar, "barCount") and bar.barCount is not None and not math.isnan(bar.barCount) else None,
            })

        summary = {
            "symbol": params.symbol,
            "duration": params.duration,
            "bar_size": params.bar_size,
            "bars_count": len(data),
            "date_range": f"{data[0]['date']} → {data[-1]['date']}",
            "bars": data,
        }

        return json.dumps(summary, indent=2, default=str)

    except Exception as e:
        logger.exception("Error getting historical data for %s", params.symbol)
        return f"Error getting historical data for {params.symbol}: {e}"


# === MARKET SCANNER ===

@mcp.tool(
    name="ib_scanner",
    annotations={
        "title": "IB Market Scanner",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": False,
        "openWorldHint": True,
    },
)
async def ib_scanner(params: ScannerInput) -> str:
    """Run a market scanner to find stocks by criteria (top gainers, losers, most active, etc.).

    Returns a ranked list of instruments matching the scanner criteria. Useful for
    finding trading opportunities, screening for unusual activity, or monitoring
    market movers.

    Common scan codes:
    - TOP_PERC_GAIN / TOP_PERC_LOSE — top % gainers / losers
    - MOST_ACTIVE — highest volume
    - HOT_BY_VOLUME — unusual volume spike
    - TOP_TRADE_COUNT — most trades
    - TOP_PRICE_RANGE — largest intraday range
    - HIGH_OPT_VOLUME_PUT_CALL_RATIO — high options put/call ratio

    Args:
        params: Scanner parameters including scan code, instrument type, location, and filters.

    Returns:
        str: Markdown table with ranked scanner results.
    """
    try:
        ib = await _get_ib()

        sub = ScannerSubscription(
            instrument=params.instrument,
            locationCode=params.location_code,
            scanCode=params.scan_code,
            numberOfRows=params.number_of_rows,
        )

        if params.above_price is not None:
            sub.abovePrice = params.above_price
        if params.below_price is not None:
            sub.belowPrice = params.below_price
        if params.above_volume is not None:
            sub.aboveVolume = params.above_volume
        if params.market_cap_above is not None:
            sub.marketCapAbove = params.market_cap_above
        if params.market_cap_below is not None:
            sub.marketCapBelow = params.market_cap_below

        results = await ib.reqScannerDataAsync(sub, [])

        if not results:
            return f"No results for scanner '{params.scan_code}' at {params.location_code}."

        # Request market data snapshots for all scanner results
        contracts = [item.contractDetails.contract for item in results]
        tickers = await ib.reqTickersAsync(*contracts)
        ticker_map = {t.contract.conId: t for t in tickers}

        lines = [
            f"# Scanner: {params.scan_code}",
            f"Location: {params.location_code} | Instrument: {params.instrument}",
            "",
            "| Rank | Symbol | Name | Close | Change % | Volume |",
            "|------|--------|------|------:|--------:|---------:|",
        ]

        for item in results:
            c = item.contractDetails.contract
            name = item.contractDetails.longName or ""
            rank = item.rank + 1  # IB ranks are 0-based

            t = ticker_map.get(c.conId)
            if t:
                close = t.close
                last = t.last
                # Compute % change from previous close
                close_valid = close is not None and not math.isnan(close) and close > 0
                last_valid = last is not None and not math.isnan(last) and last > 0
                if close_valid and last_valid:
                    pct = (last - close) / close * 100
                    close_str = f"{last:,.2f}"
                    pct_str = f"{pct:+.2f}%"
                else:
                    close_str = f"{close:,.2f}" if close_valid else "N/A"
                    pct_str = "N/A"
                vol = t.volume
                vol_str = f"{vol:,.0f}" if vol is not None and not math.isnan(vol) and vol >= 0 else "N/A"
            else:
                close_str = "N/A"
                pct_str = "N/A"
                vol_str = "N/A"

            lines.append(f"| {rank} | {c.symbol} | {name} | {close_str} | {pct_str} | {vol_str} |")

        lines.append("")
        lines.append(f"*{len(results)} results returned*")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error running scanner '%s'", params.scan_code)
        return f"Error running scanner '{params.scan_code}': {e}"


# === CONTRACT INFO ===

@mcp.tool(
    name="ib_contract_details",
    annotations={
        "title": "IB Contract Details",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def ib_contract_details(params: ContractDetailsInput) -> str:
    """Look up full contract details for a symbol.

    Returns detailed contract information including trading hours, min tick,
    multiplier, and valid exchanges.

    Args:
        params: Symbol and contract type parameters.

    Returns:
        str: Formatted contract details.
    """
    try:
        ib = await _get_ib()
        contract = _contract_from_params(
            params.symbol, params.sec_type, params.exchange, params.currency,
            params.expiry, params.strike, params.right,
        )

        details_list = await ib.reqContractDetailsAsync(contract)
        if not details_list:
            return f"No contract details found for {params.symbol}."

        lines = [f"# Contract Details: {params.symbol}", ""]

        for i, det in enumerate(details_list[:10]):  # limit to 10
            c = det.contract
            lines.append(f"## {c.symbol} ({c.secType}) - {c.exchange}")
            lines.append(f"ConId: {c.conId}")
            lines.append(f"Currency: {c.currency}")
            lines.append(f"Long name: {det.longName}")
            if c.secType in ("OPT", "FUT"):
                lines.append(f"Expiry: {c.lastTradeDateOrContractMonth}")
            if c.secType == "OPT":
                lines.append(f"Strike: {c.strike} | Right: {c.right}")
            if det.minTick:
                lines.append(f"Min tick: {det.minTick}")
            if det.contractMonth:
                lines.append(f"Contract month: {det.contractMonth}")
            lines.append("")

        if len(details_list) > 10:
            lines.append(f"... and {len(details_list) - 10} more contracts")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting contract details")
        return f"Error getting contract details: {e}"


@mcp.tool(
    name="ib_option_chains",
    annotations={
        "title": "IB Option Chain",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def ib_option_chains(params: OptionChainInput) -> str:
    """Get available option chain expirations and strikes for an underlying.

    Returns all available expiry dates and exchanges for the option chain.

    Args:
        params: Underlying symbol and exchange.

    Returns:
        str: Option chain overview with available expirations.
    """
    try:
        ib = await _get_ib()
        stock = Stock(params.symbol, params.exchange, "USD")
        await ib.qualifyContractsAsync(stock)

        chains = await ib.reqSecDefOptParamsAsync(stock.symbol, "", stock.secType, stock.conId)
        if not chains:
            return f"No option chains found for {params.symbol}."

        lines = [f"# Option Chains: {params.symbol}", ""]

        for chain in chains:
            lines.append(f"## Exchange: {chain.exchange}")
            lines.append(f"Trading class: {chain.tradingClass}")
            lines.append(f"Multiplier: {chain.multiplier}")

            expirations = sorted(chain.expirations)
            lines.append(f"Expirations ({len(expirations)}): {', '.join(expirations[:20])}")
            if len(expirations) > 20:
                lines.append(f"  ... and {len(expirations) - 20} more")

            strikes = sorted(chain.strikes)
            lines.append(f"Strikes ({len(strikes)}): {strikes[0]} to {strikes[-1]}")
            lines.append("")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting option chains")
        return f"Error getting option chains: {e}"


# === ORDER MANAGEMENT ===

@mcp.tool(
    name="ib_open_orders",
    annotations={
        "title": "IB Open Orders",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_open_orders(params: OpenOrdersInput) -> str:
    """List all currently open/pending orders.

    Returns details of all active orders including order type, status,
    quantity, and prices.

    Args:
        params: Optional symbol filter.

    Returns:
        str: Formatted list of open orders.
    """
    try:
        ib = await _get_ib()

        trades = ib.openTrades()
        if not trades:
            return "No open orders."

        if params.symbol_filter:
            flt = params.symbol_filter.upper()
            trades = [t for t in trades if flt in t.contract.symbol.upper()]

        if not trades:
            return f"No open orders matching '{params.symbol_filter}'."

        lines = ["# Open Orders", ""]

        for t in trades:
            c = t.contract
            o = t.order
            s = t.orderStatus

            symbol_info = _format_contract_display(c)

            lines.append(f"## Order #{o.orderId}: {o.action} {o.totalQuantity} {symbol_info}")
            lines.append(f"Type: {o.orderType} | TIF: {o.tif}")
            if o.lmtPrice:
                lines.append(f"Limit: {o.lmtPrice}")
            if o.auxPrice:
                lines.append(f"Stop/Aux: {o.auxPrice}")
            lines.append(f"Status: {s.status} | Filled: {s.filled}/{o.totalQuantity}")
            if s.avgFillPrice:
                lines.append(f"Avg fill: {s.avgFillPrice}")
            lines.append("")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting open orders")
        return f"Error getting open orders: {e}"


@mcp.tool(
    name="ib_prepare_order",
    annotations={
        "title": "IB Prepare Order (Step 1/2)",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_prepare_order(params: PrepareOrderInput) -> str:
    """Prepare and validate an order WITHOUT submitting it. Step 1 of 2.

    This creates a pending order and returns a confirmation token.
    The order will NOT be placed until ib_submit_order is called with the token.
    Always show the order details to the user and wait for explicit confirmation
    before calling ib_submit_order.

    ⚠️ IMPORTANT: Do NOT call ib_submit_order without the user explicitly confirming.

    Args:
        params: Full order specification (symbol, action, quantity, type, prices).

    Returns:
        str: Order summary with confirmation token for user review.
    """
    try:
        _cleanup_expired_pending()

        # Validate contract
        ib = await _get_ib()
        contract = _contract_from_params(
            params.symbol, params.sec_type, params.exchange, params.currency,
            params.expiry, params.strike, params.right,
        )
        qualified = await ib.qualifyContractsAsync(contract)
        if not qualified:
            return f"Error: Could not qualify contract for {params.symbol}. Check symbol and parameters."

        # Build order details
        order_details = {
            "symbol": params.symbol,
            "sec_type": params.sec_type,
            "exchange": params.exchange,
            "currency": params.currency,
            "action": params.action.value,
            "quantity": params.quantity,
            "order_type": params.order_type.value,
            "limit_price": params.limit_price,
            "stop_price": params.stop_price,
            "expiry": params.expiry,
            "strike": params.strike,
            "right": params.right,
            "tif": params.tif,
            "outside_rth": params.outside_rth,
            "con_id": contract.conId,
        }

        token = _generate_confirmation_token(order_details)

        _pending_orders[token] = {
            "order_details": order_details,
            "contract": contract,
            "created_at": time.time(),
        }

        # Format for user review
        symbol_display = params.symbol
        if params.sec_type == "OPT" and params.expiry:
            symbol_display += f" {params.expiry} {params.strike}{params.right}"
        elif params.sec_type == "FUT" and params.expiry:
            symbol_display += f" {params.expiry}"

        lines = [
            "# ⚠️ Order Prepared — Awaiting Confirmation",
            "",
            f"**Action:** {params.action.value} {params.quantity:,.0f} x {symbol_display} ({params.sec_type})",
            f"**Type:** {params.order_type.value}",
        ]

        if params.limit_price is not None:
            lines.append(f"**Limit price:** {params.limit_price}")
        if params.stop_price is not None:
            lines.append(f"**Stop price:** {params.stop_price}")

        lines.extend([
            f"**TIF:** {params.tif}",
            f"**Outside RTH:** {'Yes' if params.outside_rth else 'No'}",
            f"**Exchange:** {params.exchange}",
            f"**Currency:** {params.currency}",
            f"**Contract ID:** {contract.conId}",
            "",
            f"**Confirmation token:** `{token}`",
            "",
            "→ Ask the user to confirm this order before submitting.",
            f"→ Token expires in {_PENDING_TTL // 60} minutes.",
        ])

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error preparing order")
        return f"Error preparing order: {e}"


@mcp.tool(
    name="ib_submit_order",
    annotations={
        "title": "IB Submit Order (Step 2/2)",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": False,
    },
)
async def ib_submit_order(params: SubmitOrderInput) -> str:
    """Submit a previously prepared order. Step 2 of 2.

    ⚠️ CRITICAL: Only call this AFTER the user has explicitly confirmed the order.
    Uses the confirmation token from ib_prepare_order.

    Args:
        params: The confirmation token from ib_prepare_order.

    Returns:
        str: Order submission result with order ID and status.
    """
    try:
        _cleanup_expired_pending()

        token = params.confirmation_token
        if token not in _pending_orders:
            return (
                "Error: Invalid or expired confirmation token. "
                "Please use ib_prepare_order to create a new order."
            )

        pending = _pending_orders.pop(token)
        details = pending["order_details"]
        contract = pending["contract"]

        # Create the IB order object
        order_type = details["order_type"]
        if order_type == "MKT":
            order = MarketOrder(details["action"], details["quantity"])
        elif order_type == "LMT":
            order = LimitOrder(details["action"], details["quantity"], details["limit_price"])
        elif order_type == "STP":
            order = StopOrder(details["action"], details["quantity"], details["stop_price"])
        elif order_type == "STP_LMT":
            order = StopLimitOrder(
                details["action"], details["quantity"],
                details["limit_price"], details["stop_price"]
            )
        else:
            return f"Error: Unsupported order type '{order_type}'"

        order.tif = details["tif"]
        order.outsideRth = details["outside_rth"]
        _set_order_account(order)

        # Place the order
        ib = await _get_ib()
        trade = ib.placeOrder(contract, order)
        await asyncio.sleep(1)  # wait for initial status

        status = trade.orderStatus

        lines = [
            "# ✅ Order Submitted",
            "",
            f"**Order ID:** {trade.order.orderId}",
            f"**Action:** {details['action']} {details['quantity']:,.0f} x {details['symbol']}",
            f"**Type:** {details['order_type']}",
            f"**Status:** {status.status}",
        ]

        if status.filled > 0:
            lines.append(f"**Filled:** {status.filled} @ {status.avgFillPrice}")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error submitting order")
        return f"Error submitting order: {e}"


@mcp.tool(
    name="ib_cancel_order",
    annotations={
        "title": "IB Cancel Order",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": False,
    },
)
async def ib_cancel_order(params: CancelOrderInput) -> str:
    """Cancel an active order by order ID.

    ⚠️ Only cancel orders after user confirmation.

    Args:
        params: The IB order ID to cancel.

    Returns:
        str: Cancellation result.
    """
    try:
        ib = await _get_ib()
        trades = ib.openTrades()

        target = None
        for t in trades:
            if t.order.orderId == params.order_id:
                target = t
                break

        if not target:
            return f"Error: No open order found with ID {params.order_id}."

        ib.cancelOrder(target.order)
        await asyncio.sleep(1)

        return (
            f"# Order #{params.order_id} cancelled\n\n"
            f"**Symbol:** {target.contract.symbol}\n"
            f"**Action:** {target.order.action} {target.order.totalQuantity}\n"
            f"**Status:** {target.orderStatus.status}"
        )

    except Exception as e:
        logger.exception("Error cancelling order")
        return f"Error cancelling order: {e}"


# === EXECUTION HISTORY ===

@mcp.tool(
    name="ib_executions",
    annotations={
        "title": "IB Recent Executions",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_executions(params: ExecutionsInput) -> str:
    """Get execution/fill reports, optionally filtered by time period, symbol, or client ID.

    Returns fills including prices, quantities, commissions, P&L, and client IDs.
    By default returns today's executions. Use since_days to go back up to 7 days
    (requires TWS with Trade Log configured; IB Gateway only supports current day).

    Args:
        params: Optional filters — since_days, symbol_filter, client_id_filter.

    Returns:
        str: Formatted list of trade executions.
    """
    try:
        ib = await _get_ib()

        exec_filter = ExecutionFilter()

        if params.since_days > 0:
            since = datetime.now(timezone.utc) - timedelta(days=params.since_days)
            exec_filter.time = since.strftime("%Y%m%d 00:00:00")

        if params.client_id_filter is not None:
            exec_filter.clientId = params.client_id_filter

        # Request executions to refresh the cache, then read from fills()
        # which has commission reports properly matched to executions
        await ib.reqExecutionsAsync(exec_filter)
        await asyncio.sleep(1)

        fills = ib.fills()
        if not fills:
            period = f"last {params.since_days} days" if params.since_days > 0 else "today"
            return f"No executions for {period}."

        # Apply time filter on cached fills (reqExecutionsAsync filters server-side
        # but fills() returns full cache — re-filter if since_days was specified)
        if params.since_days > 0:
            since = datetime.now(timezone.utc) - timedelta(days=params.since_days)
            filtered = []
            for f in fills:
                exec_time = f.execution.time
                # IB may return time as string or datetime — normalize
                if isinstance(exec_time, str):
                    try:
                        exec_time = datetime.fromisoformat(exec_time)
                    except ValueError:
                        continue
                if not exec_time.tzinfo:
                    exec_time = exec_time.replace(tzinfo=timezone.utc)
                if exec_time >= since:
                    filtered.append(f)
            fills = filtered

        # Apply client ID filter
        if params.client_id_filter is not None:
            fills = [f for f in fills if f.execution.clientId == params.client_id_filter]

        # Apply symbol filter
        if params.symbol_filter:
            flt = params.symbol_filter.upper()
            fills = [f for f in fills if flt in f.contract.symbol.upper()]

        if not fills:
            period = f"last {params.since_days} days" if params.since_days > 0 else "today"
            return f"No executions matching filters for {period}."

        period = f"Last {params.since_days} days" if params.since_days > 0 else "Today"
        lines = [f"# Executions — {period}", ""]

        total_commission = 0.0
        for fill in fills:
            c = fill.contract
            e = fill.execution
            comm = fill.commissionReport

            symbol_info = _format_contract_display(c)

            lines.append(f"## {e.side} {e.shares:,.0f} x {symbol_info}")
            lines.append(f"Price: {e.price} | Time: {e.time}")
            lines.append(f"Exchange: {e.exchange} | Order ID: {e.orderId} | Client ID: {e.clientId}")
            if comm and comm.commission < 1e9:  # valid commission
                lines.append(f"Commission: {_format_currency(comm.commission, comm.currency)}")
                if comm.realizedPNL < 1e9:
                    lines.append(f"Realized P&L: {_format_currency(comm.realizedPNL, comm.currency)}")
                total_commission += comm.commission
            lines.append("")

        lines.append("---")
        lines.append(f"**Total commissions: {_format_currency(total_commission)}**")
        lines.append(f"**Total fills: {len(fills)}**")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting executions")
        return f"Error getting executions: {e}"


# === ACCOUNT MANAGEMENT ===

@mcp.tool(
    name="ib_managed_accounts",
    annotations={
        "title": "IB Managed Accounts",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_managed_accounts() -> str:
    """List all managed accounts, highlighting the default and any blocked accounts.

    Returns:
        str: List of accounts with their status.
    """
    try:
        ib = await _get_ib()
        accounts = ib.managedAccounts()
        if not accounts:
            return "No managed accounts found."

        default = _get_account()
        lines = ["# Managed Accounts", ""]
        for acct in accounts:
            flags = []
            if acct == default:
                flags.append("✅ default")
            if acct in BLOCKED_ACCOUNTS:
                flags.append("🚫 blocked")
            flag_str = f" ({', '.join(flags)})" if flags else ""
            lines.append(f"- **{acct}**{flag_str}")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error listing accounts")
        return f"Error listing accounts: {e}"


# === CALENDAR SPREAD / BAG ORDERS ===

class PrepareSpreadOrderInput(BaseModel):
    """Input for preparing a calendar spread (BAG) order."""
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(..., description="Futures symbol (e.g. CL, GC, ES)", min_length=1, max_length=10)
    front_expiry: str = Field(..., description="Front month expiry YYYYMM (e.g. 202605)")
    back_expiry: str = Field(..., description="Back month expiry YYYYMM (e.g. 202608)")
    action: OrderAction = Field(..., description="BUY = long front/short back spread, SELL = close/reverse")
    quantity: int = Field(..., description="Number of spread lots", gt=0, le=50)
    exchange: str = Field(default="NYMEX", description="Exchange (NYMEX, COMEX, CME, etc.)")
    currency: str = Field(default="USD", description="Currency")
    order_type: str = Field(default="MKT", description="MKT or LMT")
    limit_price: Optional[float] = Field(default=None, description="Spread limit price (front - back). Required for LMT orders.")
    tif: str = Field(default="GTC", description="Time in force: DAY, GTC")


class SubmitSpreadOrderInput(BaseModel):
    """Input for submitting a prepared spread order."""
    model_config = ConfigDict(extra="forbid")
    confirmation_token: str = Field(
        ...,
        description="Confirmation token from ib_prepare_spread_order",
        min_length=1,
        max_length=64,
    )


class SpreadMarginCheckInput(BaseModel):
    """Input for checking margin impact of a calendar spread."""
    model_config = ConfigDict(extra="forbid")
    symbol: str = Field(..., description="Futures symbol (e.g. CL, GC, ES)", min_length=1, max_length=10)
    front_expiry: str = Field(..., description="Front month expiry YYYYMM")
    back_expiry: str = Field(..., description="Back month expiry YYYYMM")
    action: OrderAction = Field(..., description="BUY or SELL")
    quantity: int = Field(..., description="Number of spread lots", gt=0, le=50)
    exchange: str = Field(default="NYMEX", description="Exchange")
    currency: str = Field(default="USD", description="Currency")


class CancelAllOrdersInput(BaseModel):
    """Input for cancelling all open orders."""
    model_config = ConfigDict(extra="forbid")
    confirm: bool = Field(..., description="Must be true to execute. Safety check.")


async def _build_spread_contract(
    ib: IB, symbol: str, front_expiry: str, back_expiry: str,
    exchange: str, currency: str
) -> tuple:
    """Build and qualify a calendar spread BAG contract.

    Returns (spread_contract, front_contract, back_contract) or raises on failure.
    """
    front = Future(symbol, front_expiry, exchange, currency=currency)
    back = Future(symbol, back_expiry, exchange, currency=currency)

    qualified = await ib.qualifyContractsAsync(front, back)
    if len(qualified) < 2:
        raise ValueError(f"Could not qualify both legs: {symbol} {front_expiry}/{back_expiry} on {exchange}")

    spread = Contract()
    spread.symbol = symbol
    spread.secType = "BAG"
    spread.currency = currency
    spread.exchange = exchange
    spread.comboLegs = [
        ComboLeg(conId=front.conId, ratio=1, action="BUY", exchange=exchange),
        ComboLeg(conId=back.conId, ratio=1, action="SELL", exchange=exchange),
    ]

    return spread, front, back


@mcp.tool(
    name="ib_prepare_spread_order",
    annotations={
        "title": "IB Prepare Calendar Spread Order (Step 1/2)",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_prepare_spread_order(params: PrepareSpreadOrderInput) -> str:
    """Prepare a calendar spread (BAG) order for futures. Step 1 of 2.

    Creates a native spread order that IB's margin engine treats as a single
    position — critical for proper margin calculation. Individual leg orders
    are evaluated as naked outrights and will be rejected in margin-constrained accounts.

    Convention:
    - BUY = long front month, short back month (enter calendar spread)
    - SELL = short front month, long back month (close/reverse calendar spread)

    ⚠️ IMPORTANT: Always use this for calendar spreads. Never submit individual legs.

    Args:
        params: Spread specification (symbol, expiries, action, quantity, order type).

    Returns:
        str: Spread order summary with confirmation token for user review.
    """
    try:
        _cleanup_expired_pending()

        ib = await _get_ib()
        spread, front, back = await _build_spread_contract(
            ib, params.symbol, params.front_expiry, params.back_expiry,
            params.exchange, params.currency
        )

        order_details = {
            "type": "calendar_spread",
            "symbol": params.symbol,
            "front_expiry": params.front_expiry,
            "back_expiry": params.back_expiry,
            "front_conId": front.conId,
            "back_conId": back.conId,
            "action": params.action.value,
            "quantity": params.quantity,
            "exchange": params.exchange,
            "currency": params.currency,
            "order_type": params.order_type,
            "limit_price": params.limit_price,
            "tif": params.tif,
        }

        token = _generate_confirmation_token(order_details)

        _pending_orders[token] = {
            "order_details": order_details,
            "spread_contract": spread,
            "created_at": time.time(),
        }

        # Try to get current prices for context
        price_info = ""
        try:
            front_ticker = ib.reqMktData(front, "", False, False)
            back_ticker = ib.reqMktData(back, "", False, False)
            await asyncio.sleep(2)

            front_mid = None
            back_mid = None
            if front_ticker.bid and front_ticker.bid > 0 and front_ticker.ask and front_ticker.ask > 0:
                front_mid = (front_ticker.bid + front_ticker.ask) / 2
            elif front_ticker.last and front_ticker.last > 0:
                front_mid = front_ticker.last

            if back_ticker.bid and back_ticker.bid > 0 and back_ticker.ask and back_ticker.ask > 0:
                back_mid = (back_ticker.bid + back_ticker.ask) / 2
            elif back_ticker.last and back_ticker.last > 0:
                back_mid = back_ticker.last

            if front_mid and back_mid:
                spread_val = front_mid - back_mid
                price_info = (
                    f"\n**Current prices:** Front=${front_mid:.2f}, Back=${back_mid:.2f}, "
                    f"Spread=${spread_val:.2f}"
                )

            ib.cancelMktData(front)
            ib.cancelMktData(back)
        except Exception:
            pass

        # Describe what happens on each action
        if params.action.value == "BUY":
            action_desc = f"BUY {params.front_expiry} / SELL {params.back_expiry} (enter long calendar spread)"
        else:
            action_desc = f"SELL {params.front_expiry} / BUY {params.back_expiry} (close/reverse calendar spread)"

        lines = [
            "# ⚠️ Calendar Spread Order Prepared — Awaiting Confirmation",
            "",
            f"**Symbol:** {params.symbol}",
            f"**Spread:** {params.front_expiry} / {params.back_expiry}",
            f"**Action:** {action_desc}",
            f"**Quantity:** {params.quantity} lots",
            f"**Order type:** {params.order_type}",
        ]

        if params.limit_price is not None:
            lines.append(f"**Limit price:** {params.limit_price}")

        lines.extend([
            f"**TIF:** {params.tif}",
            f"**Exchange:** {params.exchange}",
            f"**Front conId:** {front.conId} | **Back conId:** {back.conId}",
        ])

        if price_info:
            lines.append(price_info)

        lines.extend([
            "",
            f"**Confirmation token:** `{token}`",
            "",
            "→ Ask the user to confirm before submitting.",
            f"→ Token expires in {_PENDING_TTL // 60} minutes.",
        ])

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error preparing spread order")
        return f"Error preparing spread order: {e}"


@mcp.tool(
    name="ib_submit_spread_order",
    annotations={
        "title": "IB Submit Calendar Spread Order (Step 2/2)",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": False,
    },
)
async def ib_submit_spread_order(params: SubmitSpreadOrderInput) -> str:
    """Submit a previously prepared calendar spread order. Step 2 of 2.

    ⚠️ CRITICAL: Only call after explicit user confirmation.

    Args:
        params: Confirmation token from ib_prepare_spread_order.

    Returns:
        str: Order submission result with fill details.
    """
    try:
        _cleanup_expired_pending()

        token = params.confirmation_token
        if token not in _pending_orders:
            return (
                "Error: Invalid or expired confirmation token. "
                "Use ib_prepare_spread_order to create a new order."
            )

        pending = _pending_orders.pop(token)
        details = pending["order_details"]

        if details.get("type") != "calendar_spread":
            return "Error: Token is not for a spread order. Use ib_submit_order for regular orders."

        spread = pending["spread_contract"]

        # Build the order
        if details["order_type"] == "LMT":
            if details["limit_price"] is None:
                return "Error: limit_price required for LMT spread orders."
            order = LimitOrder(details["action"], details["quantity"], details["limit_price"])
        else:
            order = MarketOrder(details["action"], details["quantity"])

        order.tif = details["tif"]
        order.transmit = True
        _set_order_account(order)

        # Place the spread order
        ib = await _get_ib()
        trade = ib.placeOrder(spread, order)

        # Wait for fill (up to 30 seconds)
        filled = False
        for i in range(30):
            await asyncio.sleep(1)
            status = trade.orderStatus.status
            if status == "Filled":
                filled = True
                break
            if status in ("Cancelled", "Inactive"):
                # Collect error messages
                errors = [e.message for e in trade.log if e.message]
                error_str = "; ".join(errors) if errors else "Unknown reason"
                return (
                    f"# ❌ Spread Order {status}\n\n"
                    f"**Reason:** {error_str}\n"
                    f"**Action:** {details['action']} {details['quantity']} {details['symbol']} "
                    f"{details['front_expiry']}/{details['back_expiry']}"
                )

        status = trade.orderStatus

        if not filled and status.status not in ("Cancelled", "Inactive", "Filled"):
            lines = [
                "# ⏳ Calendar Spread Order Working",
                "",
                f"**Order ID:** {trade.order.orderId}",
                f"**Symbol:** {details['symbol']} {details['front_expiry']}/{details['back_expiry']}",
                f"**Action:** {details['action']} {details['quantity']} lots",
                f"**Status:** {status.status}",
                "",
                "*Order did not fill within 30 seconds. Check ib_open_orders for updates.*",
            ]
            return "\n".join(lines)

        lines = [
            "# ✅ Calendar Spread Order Submitted",
            "",
            f"**Order ID:** {trade.order.orderId}",
            f"**Symbol:** {details['symbol']} {details['front_expiry']}/{details['back_expiry']}",
            f"**Action:** {details['action']} {details['quantity']} lots",
            f"**Status:** {status.status}",
        ]

        if status.filled > 0:
            lines.append(f"**Filled:** {status.filled} @ spread price {status.avgFillPrice}")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error submitting spread order")
        return f"Error submitting spread order: {e}"


# === SPREAD MARGIN CHECK ===

@mcp.tool(
    name="ib_spread_margin_check",
    annotations={
        "title": "IB Calendar Spread Margin Check",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_spread_margin_check(params: SpreadMarginCheckInput) -> str:
    """Check margin impact of a calendar spread WITHOUT placing any order.

    Uses IB's what-if order mechanism on a native BAG contract to show
    accurate spread margin (not outright margin for individual legs).

    Args:
        params: Spread specification for margin analysis.

    Returns:
        str: Margin requirements, equity impact, and commission estimate.
    """
    try:
        ib = await _get_ib()
        spread, front, back = await _build_spread_contract(
            ib, params.symbol, params.front_expiry, params.back_expiry,
            params.exchange, params.currency
        )

        order = MarketOrder(params.action.value, params.quantity)
        _set_order_account(order)

        state = await ib.whatIfOrderAsync(spread, order)

        if not state:
            return f"No margin data returned for {params.symbol} spread."

        _m = _format_margin_value

        action_desc = "BUY (enter)" if params.action.value == "BUY" else "SELL (close/reverse)"

        lines = [
            f"# Spread Margin Check: {params.action.value} {params.quantity} {params.symbol} "
            f"{params.front_expiry}/{params.back_expiry}",
            "",
            f"**Action:** {action_desc}",
            "",
            "## Margin Requirements",
            "",
            "| | Before | After | Change |",
            "|--|--------|-------|--------|",
            f"| Initial Margin | {_m(state.initMarginBefore)} | {_m(state.initMarginAfter)} | {_m(state.initMarginChange)} |",
            f"| Maint. Margin | {_m(state.maintMarginBefore)} | {_m(state.maintMarginAfter)} | {_m(state.maintMarginChange)} |",
            f"| Equity w/ Loan | {_m(state.equityWithLoanBefore)} | {_m(state.equityWithLoanAfter)} | {_m(state.equityWithLoanChange)} |",
            "",
        ]

        try:
            comm = float(state.commission)
            if comm < 1e9:
                lines.append(f"**Commission estimate:** {_format_currency(comm)}")
        except (ValueError, TypeError):
            pass

        if state.warningText:
            lines.extend(["", f"**⚠️ Warning:** {state.warningText}"])

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error checking spread margin")
        return f"Error checking spread margin: {e}"


# === ORPHANED ORDER CLEANUP ===

@mcp.tool(
    name="ib_cancel_all_orders",
    annotations={
        "title": "IB Cancel All Orders",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": False,
    },
)
async def ib_cancel_all_orders(params: CancelAllOrdersInput) -> str:
    """Cancel ALL open orders. Use to clean up orphaned/phantom orders that eat margin.

    ⚠️ DESTRUCTIVE: Cancels every open order on the account. Use with caution.

    Args:
        params: Must set confirm=true as a safety check.

    Returns:
        str: Number of orders cancelled and their details.
    """
    if not params.confirm:
        return "Safety check failed: set confirm=true to cancel all orders."

    try:
        ib = await _get_ib()

        trades = ib.openTrades()
        if not trades:
            return "No open orders to cancel."

        cancelled = []
        for t in trades:
            try:
                ib.cancelOrder(t.order)
                cancelled.append(
                    f"- Order #{t.order.orderId}: {t.order.action} {t.order.totalQuantity} "
                    f"{t.contract.symbol} ({t.orderStatus.status})"
                )
            except Exception as e:
                cancelled.append(f"- Order #{t.order.orderId}: FAILED to cancel — {e}")

        await asyncio.sleep(1)

        lines = [
            f"# Cancelled {len(cancelled)} Orders",
            "",
        ] + cancelled

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error cancelling orders")
        return f"Error cancelling orders: {e}"


# === POSITION SUMMARY (SPREAD-AWARE) ===

@mcp.tool(
    name="ib_positions_summary",
    annotations={
        "title": "IB Positions Summary (Spread-Aware)",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    },
)
async def ib_positions_summary() -> str:
    """Get positions grouped by symbol, identifying calendar spreads.

    Groups positions by underlying symbol, detects spread positions
    (matching symbol with different expiries), and shows net exposure.

    Returns:
        str: Grouped position summary with spread detection.
    """
    try:
        ib = await _get_ib()
        positions = await ib.reqPositionsAsync()

        if not positions:
            return "No positions found."

        # Filter out blocked accounts
        if BLOCKED_ACCOUNTS:
            positions = [p for p in positions if p.account not in BLOCKED_ACCOUNTS]

        # Group by symbol
        groups: Dict[str, list] = {}
        for p in positions:
            groups.setdefault(p.contract.symbol, []).append(p)

        portfolio_map: Dict[int, Any] = {}
        for item in ib.portfolio():
            portfolio_map[item.contract.conId] = item

        lines = ["# Positions Summary", ""]

        for symbol, pos_list in sorted(groups.items()):
            lines.append(f"## {symbol}")

            # Detect if this is a spread (same symbol, multiple expiries, opposing directions)
            futures = [p for p in pos_list if p.contract.secType == "FUT"]
            if len(futures) >= 2:
                long_legs = [p for p in futures if p.position > 0]
                short_legs = [p for p in futures if p.position < 0]
                if long_legs and short_legs:
                    lines.append("📊 **Calendar spread detected**")

            net_qty = 0
            total_pnl = 0.0
            has_pnl = False

            for p in sorted(pos_list, key=lambda x: x.contract.lastTradeDateOrContractMonth or ""):
                c = p.contract
                expiry = c.lastTradeDateOrContractMonth or ""
                sec_info = f"{c.secType}"
                if expiry:
                    sec_info += f" {expiry}"
                if c.secType == "OPT":
                    sec_info += f" {c.strike}{c.right}"

                line = f"  - {sec_info}: **{p.position:+,.0f}** @ avg {p.avgCost:,.2f}"

                pf = portfolio_map.get(c.conId)
                if pf:
                    has_pnl = True
                    line += f" | mkt {pf.marketPrice:,.2f} | P&L {pf.unrealizedPNL:+,.2f}"
                    total_pnl += pf.unrealizedPNL

                lines.append(line)
                net_qty += p.position

            lines.append(f"  **Net exposure:** {net_qty:+,.0f}")
            if has_pnl:
                lines.append(f"  **Unrealized P&L:** {total_pnl:+,.2f}")
            lines.append("")

        return "\n".join(lines)

    except Exception as e:
        logger.exception("Error getting position summary")
        return f"Error getting position summary: {e}"


# ─── Entry Point ──────────────────────────────────────────────────────────────

if __name__ == "__main__":
    mcp.run()
