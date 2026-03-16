"""
Historical data collector for MOC algo backtesting.

IB doesn't provide historical auction imbalance data, so we:
1. Collect live imbalance data daily (starting now)
2. Also pull historical 1-min bars for the 3:30-4:00 window to build a proxy backtest
3. Pull historical closing auction data where available

Data is stored in JSON lines format for easy analysis.
"""
from __future__ import annotations
import asyncio, json, os, time, math
from datetime import datetime, timedelta
from pathlib import Path

asyncio.set_event_loop(asyncio.new_event_loop())
from ib_insync import IB, Stock, Future, Contract

DATA_DIR = Path(__file__).parent.parent / "moc_data"


def ensure_data_dir():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    (DATA_DIR / "live").mkdir(exist_ok=True)
    (DATA_DIR / "historical").mkdir(exist_ok=True)
    (DATA_DIR / "proxy").mkdir(exist_ok=True)


def collect_live_snapshot(ib: IB, signals_cfg: dict) -> dict:
    """
    Collect a single snapshot of all auction tick data.
    Returns dict keyed by symbol.
    """
    tickers = {}
    for sym, cfg in signals_cfg.items():
        contract = Stock(sym, cfg["exchange"], "USD")
        try:
            ib.qualifyContracts(contract)
            t = ib.reqMktData(contract, genericTickList="225", snapshot=False)
            tickers[sym] = t
        except:
            pass

    ib.sleep(5)  # Let data populate

    snapshot = {
        "timestamp": time.time(),
        "iso_time": datetime.utcnow().isoformat() + "Z",
        "symbols": {},
    }

    for sym, t in tickers.items():
        def safe(v):
            if v is None or (isinstance(v, float) and math.isnan(v)):
                return None
            return v

        snapshot["symbols"][sym] = {
            "imbalance": safe(t.auctionImbalance),
            "auction_volume": safe(t.auctionVolume),
            "auction_price": safe(t.auctionPrice),
            "last": safe(t.last),
            "bid": safe(t.bid),
            "ask": safe(t.ask),
            "close": safe(t.close),
            "volume": safe(t.volume),
        }

    return snapshot


def save_live_snapshot(snapshot: dict, date_str: str = None):
    """Append snapshot to today's JSONL file."""
    ensure_data_dir()
    if date_str is None:
        date_str = datetime.utcnow().strftime("%Y-%m-%d")
    filepath = DATA_DIR / "live" / f"{date_str}.jsonl"
    with open(filepath, "a") as f:
        f.write(json.dumps(snapshot) + "\n")
    return filepath


def pull_historical_close_bars(ib: IB, symbols: list[tuple[str, str]],
                                 days: int = 30) -> dict:
    """
    Pull historical 1-minute bars for the closing window (3:30-4:00 ET)
    for the past N trading days.
    
    This gives us:
    - Volume profile in the last 30 minutes
    - Price movement direction in the close
    - Closing vs. prior close direction
    
    Not actual imbalance data, but a usable proxy for backtesting.
    """
    ensure_data_dir()
    all_data = {}

    for sym, exchange in symbols:
        contract = Stock(sym, exchange, "USD")
        try:
            ib.qualifyContracts(contract)
        except:
            continue

        # Request historical data — 1 min bars, last N days
        bars = ib.reqHistoricalData(
            contract,
            endDateTime="",
            durationStr=f"{days} D",
            barSizeSetting="1 min",
            whatToShow="TRADES",
            useRTH=True,
            formatDate=1,
        )

        if not bars:
            continue

        # Filter to 3:30-4:00 window
        close_bars = []
        for bar in bars:
            bar_time = bar.date
            if hasattr(bar_time, 'hour'):
                if bar_time.hour == 15 and bar_time.minute >= 30:
                    close_bars.append({
                        "date": bar_time.strftime("%Y-%m-%d"),
                        "time": bar_time.strftime("%H:%M:%S"),
                        "open": bar.open,
                        "high": bar.high,
                        "low": bar.low,
                        "close": bar.close,
                        "volume": bar.volume,
                        "average": bar.average,
                        "barCount": bar.barCount,
                    })

        all_data[sym] = close_bars

        # Save per-symbol
        filepath = DATA_DIR / "historical" / f"{sym}_close_bars.json"
        with open(filepath, "w") as f:
            json.dump(close_bars, f, indent=2)

        ib.sleep(1)  # Rate limit

    return all_data


def pull_proxy_backtest_data(ib: IB, signals_cfg: dict,
                              instruments_cfg: dict, days: int = 30):
    """
    Pull data needed for proxy backtesting:
    1. ETF closing-window bars (signal source)
    2. Futures closing-window bars (execution target)
    
    We can then test: "If ETF moved X% in last 10 min, what did futures do?"
    This isn't imbalance-based, but gives us directional correlation data.
    """
    ensure_data_dir()

    # ETF bars
    etf_symbols = [(sym, cfg["exchange"]) for sym, cfg in signals_cfg.items()]
    etf_data = pull_historical_close_bars(ib, etf_symbols, days)

    # Futures bars
    futures_data = {}
    for sym, cfg in instruments_cfg.items():
        contract = Future(sym, exchange=cfg["exchange"], currency="USD")
        try:
            details = ib.reqContractDetails(contract)
            if not details:
                continue
            front = min(details, key=lambda d: d.contract.lastTradeDateOrContractMonth)
            qualified = front.contract
            ib.qualifyContracts(qualified)

            bars = ib.reqHistoricalData(
                qualified,
                endDateTime="",
                durationStr=f"{days} D",
                barSizeSetting="1 min",
                whatToShow="TRADES",
                useRTH=True,
                formatDate=1,
            )

            close_bars = []
            for bar in bars:
                bar_time = bar.date
                if hasattr(bar_time, 'hour'):
                    if bar_time.hour == 15 and bar_time.minute >= 30:
                        close_bars.append({
                            "date": bar_time.strftime("%Y-%m-%d"),
                            "time": bar_time.strftime("%H:%M:%S"),
                            "open": bar.open,
                            "high": bar.high,
                            "low": bar.low,
                            "close": bar.close,
                            "volume": bar.volume,
                        })

            futures_data[sym] = close_bars
            filepath = DATA_DIR / "historical" / f"{sym}_close_bars.json"
            with open(filepath, "w") as f:
                json.dump(close_bars, f, indent=2)

            ib.sleep(1)
        except Exception as e:
            print(f"  ✗ {sym}: {e}")

    # Save combined proxy dataset
    proxy = {
        "generated": datetime.utcnow().isoformat() + "Z",
        "days": days,
        "etf_symbols": list(etf_data.keys()),
        "futures_symbols": list(futures_data.keys()),
    }
    with open(DATA_DIR / "proxy" / "metadata.json", "w") as f:
        json.dump(proxy, f, indent=2)

    return etf_data, futures_data


def load_live_data(date_str: str = None) -> list[dict]:
    """Load live snapshots for a given date."""
    ensure_data_dir()
    if date_str is None:
        date_str = datetime.utcnow().strftime("%Y-%m-%d")
    filepath = DATA_DIR / "live" / f"{date_str}.jsonl"
    if not filepath.exists():
        return []
    data = []
    with open(filepath) as f:
        for line in f:
            if line.strip():
                data.append(json.loads(line))
    return data
