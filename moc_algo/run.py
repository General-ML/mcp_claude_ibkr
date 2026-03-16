#!/usr/bin/env python3
"""
MOC Imbalance Algo — Main Runner

Connects to IBKR, monitors auction imbalance data for 18 ETFs,
generates weighted signals, and executes on micro futures.

Usage:
  python run.py                    # dry-run (default)
  python run.py --live             # live execution
  python run.py --collect-only     # just collect data, no trading
  python run.py --backtest         # run proxy backtest
  python run.py --pull-history 30  # pull 30 days of historical close bars
"""
import asyncio
asyncio.set_event_loop(asyncio.new_event_loop())

import argparse, json, logging, math, os, sys, time
from datetime import datetime, timezone
from pathlib import Path

from ib_insync import IB, Stock

# Local imports
sys.path.insert(0, str(Path(__file__).parent))
from signals import SignalProcessor, TickSnapshot
from executor import Executor
from data_collector import (
    collect_live_snapshot, save_live_snapshot,
    pull_proxy_backtest_data,
)
from backtest import proxy_backtest, format_backtest_results

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("moc_algo")

CONFIG_PATH = Path(__file__).parent / "config.json"
IB_CONFIG_PATH = Path(__file__).parent.parent / "config.local.json"


def load_configs():
    with open(CONFIG_PATH) as f:
        algo_cfg = json.load(f)
    with open(IB_CONFIG_PATH) as f:
        ib_cfg = json.load(f)
    return algo_cfg, ib_cfg


def connect_ib(ib_cfg: dict, client_offset: int = 30) -> IB:
    ib = IB()
    ib.connect(
        ib_cfg["tws_host"],
        ib_cfg["tws_port"],
        clientId=ib_cfg["client_id"] + client_offset,
        timeout=ib_cfg["connect_timeout"],
    )
    return ib


def subscribe_signals(ib: IB, signals_cfg: dict) -> dict:
    """Subscribe to auction tick 225 for all signal symbols. Returns ticker map."""
    tickers = {}
    for sym, cfg in signals_cfg.items():
        contract = Stock(sym, cfg["exchange"], "USD")
        try:
            ib.qualifyContracts(contract)
            t = ib.reqMktData(contract, genericTickList="225", snapshot=False)
            tickers[sym] = (t, cfg)
            log.info(f"Subscribed: {sym} ({cfg['label']})")
        except Exception as e:
            log.warning(f"Failed to subscribe {sym}: {e}")
    return tickers


def read_tickers(tickers: dict) -> dict:
    """Read current state of all tickers into TickSnapshot dict."""
    snapshots = {}
    for sym, (t, cfg) in tickers.items():
        def safe(v):
            if v is None or (isinstance(v, float) and math.isnan(v)):
                return None
            return v

        snapshots[sym] = TickSnapshot(
            symbol=sym,
            timestamp=time.time(),
            imbalance=safe(t.auctionImbalance),
            auction_volume=safe(t.auctionVolume),
            auction_price=safe(t.auctionPrice),
            last=safe(t.last),
            bid=safe(t.bid),
            ask=safe(t.ask),
            close=safe(t.close),
        )
    return snapshots


def get_et_time() -> datetime:
    """Get current Eastern Time."""
    from datetime import timedelta
    utc_now = datetime.now(timezone.utc)
    # Simplified ET offset (DST-aware would need pytz/zoneinfo)
    # March-November: UTC-4 (EDT), November-March: UTC-5 (EST)
    month = utc_now.month
    if 3 <= month <= 10:
        offset = timedelta(hours=-4)
    else:
        offset = timedelta(hours=-5)
    return utc_now + offset


def time_str_to_seconds(t_str: str) -> int:
    """Convert "HH:MM:SS" to seconds since midnight."""
    parts = t_str.split(":")
    return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(parts[2])


def current_et_seconds() -> int:
    et = get_et_time()
    return et.hour * 3600 + et.minute * 60 + et.second


def run_algo(dry_run: bool = True, collect_only: bool = False):
    """Main algo loop."""
    algo_cfg, ib_cfg = load_configs()
    timing = algo_cfg["timing"]

    mode = "COLLECT-ONLY" if collect_only else ("DRY RUN" if dry_run else "🔴 LIVE")
    log.info(f"=" * 60)
    log.info(f"  MOC IMBALANCE ALGO — {mode}")
    log.info(f"=" * 60)

    # Connect
    ib = connect_ib(ib_cfg)
    log.info(f"Connected to IB @ {ib_cfg['tws_host']}:{ib_cfg['tws_port']}")

    # Subscribe to signals
    tickers = subscribe_signals(ib, algo_cfg["signals"])
    log.info(f"{len(tickers)} symbols subscribed")

    # Initialize signal processor
    processor = SignalProcessor(algo_cfg)

    # Initialize executor (unless collect-only)
    executor = None
    if not collect_only:
        executor = Executor(ib, algo_cfg, ib_cfg["default_account"], dry_run=dry_run)
        # Pre-qualify futures contracts
        loop = asyncio.get_event_loop()
        loop.run_until_complete(executor.pre_qualify_contracts())
        log.info("Futures contracts pre-qualified")

    # Timing targets
    signal_start = time_str_to_seconds(timing["signal_start_et"])
    entry_start = time_str_to_seconds(timing["entry_window_start_et"])
    entry_end = time_str_to_seconds(timing["entry_window_end_et"])
    flatten_time = time_str_to_seconds(timing["flatten_time_et"])
    disconnect_time = time_str_to_seconds(timing["disconnect_time_et"])

    date_str = datetime.utcnow().strftime("%Y-%m-%d")
    cycle = 0
    has_entered = False
    signals_printed = 0

    try:
        while True:
            ib.sleep(5)  # 5-second polling
            cycle += 1
            now_s = current_et_seconds()
            et = get_et_time()
            et_str = et.strftime("%H:%M:%S ET")

            # Read current state
            snapshots = read_tickers(tickers)
            processor.ingest(snapshots)

            # Save live data
            live_snap = collect_live_snapshot(ib, algo_cfg["signals"])
            save_live_snapshot(live_snap, date_str)

            # Phase 1: Before signal window — just collecting
            if now_s < signal_start:
                if cycle % 12 == 0:  # Every minute
                    log.info(f"[{et_str}] Pre-signal phase. Collecting data...")
                continue

            # Phase 2: Signal window (3:45-3:50) — computing signals
            if now_s < entry_start:
                signals = processor.compute_signals()
                if signals and cycle % 6 == 0:  # Every 30s
                    signals_printed += 1
                    log.info(f"\n[{et_str}] SIGNAL UPDATE #{signals_printed}:")
                    for s in signals[:6]:
                        log.info(f"  {s.instrument} {s.direction} score={s.score:.2f} "
                                 f"raw_imb={s.raw_imbalance:+,.0f}")
                continue

            # Phase 3: Entry window (3:50-3:55) — execute if signals strong enough
            if now_s < entry_end and not has_entered and executor and not collect_only:
                signals = processor.compute_signals()
                min_score = algo_cfg["risk"]["min_imbalance_score"]

                for signal in signals:
                    if signal.score >= min_score and signal.tradeable:
                        pos = executor.enter_position(
                            signal.instrument, signal.direction, signal.score
                        )
                        if pos:
                            log.info(f"✅ ENTERED: {pos.instrument} "
                                     f"{'LONG' if pos.direction == 'BUY' else 'SHORT'} "
                                     f"@ {pos.entry_price:.2f}")

                if executor.open_positions:
                    has_entered = True

            # Phase 4: Monitoring (3:55-3:59) — watch P&L, check stops
            if entry_end <= now_s < flatten_time and executor:
                executor.update_pnl()
                executor.check_stops()

                if cycle % 6 == 0 and executor.open_positions:
                    log.info(f"\n[{et_str}] POSITION UPDATE:")
                    log.info(executor.get_summary())

            # Phase 5: Flatten (3:59)
            if now_s >= flatten_time and executor and executor.open_positions:
                log.info(f"\n[{et_str}] ⏰ FLATTEN TIME")
                executor.flatten_all("scheduled_flatten")
                log.info(executor.get_summary())

            # Phase 6: Disconnect (4:02)
            if now_s >= disconnect_time:
                log.info(f"\n[{et_str}] Session complete.")
                break

    except KeyboardInterrupt:
        log.info("\nInterrupted by user")
        if executor and executor.open_positions:
            log.info("Flattening positions...")
            executor.flatten_all("user_interrupt")
    finally:
        # Final summary
        if executor:
            log.info("\n" + executor.get_summary())

            # Save session results
            results = {
                "date": date_str,
                "mode": mode,
                "positions": [],
            }
            for p in executor.closed_positions + executor.open_positions:
                results["positions"].append({
                    "instrument": p.instrument,
                    "direction": p.direction,
                    "entry": p.entry_price,
                    "exit": p.exit_price,
                    "pnl": p.pnl,
                    "reason": p.exit_reason,
                    "score": p.signal_score,
                })

            results_dir = Path(__file__).parent.parent / "moc_data" / "sessions"
            results_dir.mkdir(parents=True, exist_ok=True)
            with open(results_dir / f"{date_str}.json", "w") as f:
                json.dump(results, f, indent=2)

        ib.disconnect()
        log.info("Disconnected.")


def run_backtest():
    """Run proxy backtest on historical data."""
    algo_cfg, _ = load_configs()
    results = proxy_backtest(algo_cfg["signals"], algo_cfg["instruments"])
    print(format_backtest_results(results))


def pull_history(days: int):
    """Pull historical close-window bars for proxy backtesting."""
    algo_cfg, ib_cfg = load_configs()
    ib = connect_ib(ib_cfg, client_offset=31)
    log.info(f"Pulling {days} days of historical close-window bars...")
    etf_data, futures_data = pull_proxy_backtest_data(
        ib, algo_cfg["signals"], algo_cfg["instruments"], days
    )
    log.info(f"ETF data: {len(etf_data)} symbols")
    log.info(f"Futures data: {len(futures_data)} symbols")
    log.info(f"Saved to {Path(__file__).parent.parent / 'moc_data'}")
    ib.disconnect()


def main():
    parser = argparse.ArgumentParser(description="MOC Imbalance Algo")
    parser.add_argument("--live", action="store_true", help="Enable live trading")
    parser.add_argument("--collect-only", action="store_true", help="Only collect data")
    parser.add_argument("--backtest", action="store_true", help="Run proxy backtest")
    parser.add_argument("--pull-history", type=int, metavar="DAYS",
                        help="Pull N days of historical close bars")
    args = parser.parse_args()

    if args.backtest:
        run_backtest()
    elif args.pull_history:
        pull_history(args.pull_history)
    else:
        run_algo(dry_run=not args.live, collect_only=args.collect_only)


if __name__ == "__main__":
    main()
