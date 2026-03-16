#!/usr/bin/env python3
"""
Proxy backtester for MOC algo.

Since historical auction imbalance data isn't available through IB,
we use a proxy signal: closing-window volume and price direction.

Hypothesis: Large volume + directional price movement in the last 10 min
of the ETF market correlates with next-open direction for futures.

This proxy will be replaced with real imbalance-based backtest once we
have 5+ days of collected live data.

Usage:
  python backtest.py --data-dir ../moc_data --days 30
  python backtest.py --live-data 2026-03-10  # backtest on collected live data
"""
from __future__ import annotations
import argparse, json, math, os, sys
from pathlib import Path
from dataclasses import dataclass
from collections import defaultdict

DATA_DIR = Path(__file__).parent.parent / "moc_data"


@dataclass
class ProxyTrade:
    date: str
    signal_sym: str
    trade_sym: str
    direction: str
    signal_strength: float
    entry_price: float
    exit_price: float
    pnl_points: float
    pnl_usd: float


def load_historical_bars(sym: str) -> list[dict]:
    """Load historical close-window bars for a symbol."""
    filepath = DATA_DIR / "historical" / f"{sym}_close_bars.json"
    if not filepath.exists():
        return []
    with open(filepath) as f:
        return json.load(f)


def proxy_backtest(signals_cfg: dict, instruments_cfg: dict,
                   min_volume_ratio: float = 1.5,
                   min_price_move_pct: float = 0.05) -> dict:
    """
    Proxy backtest using closing-window price/volume patterns.
    
    Strategy:
    1. For each trading day, look at ETF bars 3:50-3:59
    2. Compute: volume_ratio = avg volume in 3:50-59 / avg volume in 3:30-49
    3. Compute: price_direction = close of 3:59 bar vs open of 3:50 bar
    4. If volume_ratio > threshold AND price move > threshold:
       → Signal = direction of price move
    5. Execute on corresponding futures at 3:50 bar open, exit at 3:59 bar close
    6. Compute P&L
    
    Returns backtest results summary.
    """
    # Load ETF data
    etf_data = {}
    for sym in signals_cfg:
        bars = load_historical_bars(sym)
        if bars:
            etf_data[sym] = bars

    # Load futures data
    futures_data = {}
    for sym in instruments_cfg:
        bars = load_historical_bars(sym)
        if bars:
            futures_data[sym] = bars

    if not etf_data:
        return {"error": "No historical ETF data found. Run data collection first."}

    # Group bars by date
    def group_by_date(bars):
        by_date = defaultdict(list)
        for bar in bars:
            by_date[bar["date"]].append(bar)
        return dict(by_date)

    etf_by_date = {sym: group_by_date(bars) for sym, bars in etf_data.items()}
    futures_by_date = {sym: group_by_date(bars) for sym, bars in futures_data.items()}

    # Run proxy backtest
    trades = []
    daily_results = defaultdict(lambda: {"signals": [], "trades": [], "pnl": 0})

    # Get all dates
    all_dates = set()
    for sym_dates in etf_by_date.values():
        all_dates.update(sym_dates.keys())
    all_dates = sorted(all_dates)

    for date in all_dates:
        for etf_sym, cfg in signals_cfg.items():
            trade_instrument = cfg.get("trade")
            if not trade_instrument or trade_instrument not in futures_data:
                continue

            if date not in etf_by_date.get(etf_sym, {}):
                continue

            bars = etf_by_date[etf_sym][date]
            # Split into early (3:30-3:49) and late (3:50-3:59) windows
            early = [b for b in bars if b["time"] < "15:50:00"]
            late = [b for b in bars if b["time"] >= "15:50:00"]

            if not early or not late:
                continue

            # Volume ratio
            avg_early_vol = sum(b["volume"] for b in early) / len(early)
            avg_late_vol = sum(b["volume"] for b in late) / len(late)

            if avg_early_vol == 0:
                continue
            vol_ratio = avg_late_vol / avg_early_vol

            # Price direction in late window
            late_open = late[0]["open"]
            late_close = late[-1]["close"]
            if late_open == 0:
                continue
            price_move_pct = (late_close - late_open) / late_open * 100

            # Signal check
            if vol_ratio < min_volume_ratio:
                continue
            if abs(price_move_pct) < min_price_move_pct:
                continue

            direction = "BUY" if price_move_pct > 0 else "SELL"
            signal_strength = min(vol_ratio / 3.0, 1.0) * min(abs(price_move_pct) / 0.2, 1.0)

            # Execute on futures
            if date not in futures_by_date.get(trade_instrument, {}):
                continue
            fut_bars = futures_by_date[trade_instrument][date]
            fut_late = [b for b in fut_bars if b["time"] >= "15:50:00"]
            if not fut_late:
                continue

            entry = fut_late[0]["open"]
            exit_price = fut_late[-1]["close"]
            multiplier = instruments_cfg[trade_instrument].get("multiplier", 1)

            if direction == "BUY":
                pnl_points = exit_price - entry
            else:
                pnl_points = entry - exit_price
            pnl_usd = pnl_points * multiplier

            trade = ProxyTrade(
                date=date,
                signal_sym=etf_sym,
                trade_sym=trade_instrument,
                direction=direction,
                signal_strength=signal_strength,
                entry_price=entry,
                exit_price=exit_price,
                pnl_points=pnl_points,
                pnl_usd=pnl_usd,
            )
            trades.append(trade)
            daily_results[date]["trades"].append(trade)
            daily_results[date]["pnl"] += pnl_usd

    # Summary statistics
    if not trades:
        return {
            "total_trades": 0,
            "message": "No trades generated. May need lower thresholds or more data.",
        }

    wins = [t for t in trades if t.pnl_usd > 0]
    losses = [t for t in trades if t.pnl_usd <= 0]
    total_pnl = sum(t.pnl_usd for t in trades)
    avg_win = sum(t.pnl_usd for t in wins) / len(wins) if wins else 0
    avg_loss = sum(t.pnl_usd for t in losses) / len(losses) if losses else 0

    # Per-instrument breakdown
    by_instrument = defaultdict(list)
    for t in trades:
        by_instrument[t.trade_sym].append(t)

    instrument_stats = {}
    for sym, sym_trades in by_instrument.items():
        sym_wins = [t for t in sym_trades if t.pnl_usd > 0]
        instrument_stats[sym] = {
            "trades": len(sym_trades),
            "wins": len(sym_wins),
            "win_rate": len(sym_wins) / len(sym_trades) * 100,
            "total_pnl": sum(t.pnl_usd for t in sym_trades),
            "avg_pnl": sum(t.pnl_usd for t in sym_trades) / len(sym_trades),
        }

    return {
        "total_trades": len(trades),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": len(wins) / len(trades) * 100,
        "total_pnl": total_pnl,
        "avg_pnl_per_trade": total_pnl / len(trades),
        "avg_win": avg_win,
        "avg_loss": avg_loss,
        "profit_factor": abs(sum(t.pnl_usd for t in wins) / sum(t.pnl_usd for t in losses)) if losses else float("inf"),
        "best_trade": max(trades, key=lambda t: t.pnl_usd).pnl_usd,
        "worst_trade": min(trades, key=lambda t: t.pnl_usd).pnl_usd,
        "trading_days": len(daily_results),
        "instrument_breakdown": instrument_stats,
    }


def format_backtest_results(results: dict) -> str:
    """Format backtest results as readable report."""
    if "error" in results:
        return f"❌ {results['error']}"

    if results["total_trades"] == 0:
        return results.get("message", "No trades")

    lines = [
        "=" * 60,
        "  MOC ALGO — PROXY BACKTEST RESULTS",
        "=" * 60,
        "",
        f"  Period: {results['trading_days']} trading days",
        f"  Total trades: {results['total_trades']}",
        f"  Win rate: {results['win_rate']:.1f}% ({results['wins']}W / {results['losses']}L)",
        f"  Total P&L: ${results['total_pnl']:+,.2f}",
        f"  Avg P&L per trade: ${results['avg_pnl_per_trade']:+,.2f}",
        f"  Avg win: ${results['avg_win']:+,.2f}",
        f"  Avg loss: ${results['avg_loss']:+,.2f}",
        f"  Profit factor: {results['profit_factor']:.2f}",
        f"  Best trade: ${results['best_trade']:+,.2f}",
        f"  Worst trade: ${results['worst_trade']:+,.2f}",
        "",
        "  Per-Instrument:",
    ]

    for sym, stats in results.get("instrument_breakdown", {}).items():
        lines.append(f"    {sym}: {stats['trades']} trades, "
                     f"{stats['win_rate']:.0f}% win rate, "
                     f"${stats['total_pnl']:+,.2f} total")

    lines.append("")
    lines.append("  ⚠️  PROXY BACKTEST — uses price/volume patterns, not actual imbalances")
    lines.append("  Real imbalance backtest available after 5+ days of live data collection")
    lines.append("=" * 60)
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default=str(Path(__file__).parent / "config.json"))
    parser.add_argument("--vol-ratio", type=float, default=1.5, help="Min volume ratio threshold")
    parser.add_argument("--min-move", type=float, default=0.05, help="Min price move % threshold")
    args = parser.parse_args()

    with open(args.config) as f:
        config = json.load(f)

    results = proxy_backtest(
        config["signals"],
        config["instruments"],
        min_volume_ratio=args.vol_ratio,
        min_price_move_pct=args.min_move,
    )
    print(format_backtest_results(results))
