#!/usr/bin/env python3
"""
MOC Imbalance Scanner
Connects to IBKR, subscribes to auction tick 225 for a watchlist,
and prints imbalance data every N seconds.

Usage: ./moc-scanner.py [--interval 10] [--duration 900] [--json]
"""
import asyncio
asyncio.set_event_loop(asyncio.new_event_loop())

import argparse, json, sys, time
from datetime import datetime
from ib_insync import *

WATCHLIST = [
    # Major indices
    ("SPY",  "ARCA",    "S&P 500"),
    ("QQQ",  "NASDAQ",  "Nasdaq 100"),
    ("DIA",  "ARCA",    "Dow 30"),
    ("IWM",  "ARCA",    "Russell 2000"),
    # Sectors
    ("XLE",  "ARCA",    "Energy"),
    ("XLF",  "ARCA",    "Financials"),
    ("XLK",  "ARCA",    "Technology"),
    ("XLI",  "ARCA",    "Industrials"),
    ("XLP",  "ARCA",    "Consumer Staples"),
    ("XLU",  "ARCA",    "Utilities"),
    ("XLV",  "ARCA",    "Healthcare"),
    ("XLB",  "ARCA",    "Materials"),
    ("XLRE", "ARCA",    "Real Estate"),
    # Thematic
    ("GLD",  "ARCA",    "Gold"),
    ("USO",  "ARCA",    "Oil"),
    ("TLT",  "NASDAQ",  "20Y+ Treasury"),
    ("JETS", "ARCA",    "Airlines"),
    ("UNG",  "ARCA",    "Natural Gas"),
]

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval", type=int, default=10, help="Seconds between scans")
    parser.add_argument("--duration", type=int, default=1200, help="Total seconds to run (default 20 min)")
    parser.add_argument("--json", action="store_true", help="Output JSON instead of table")
    args = parser.parse_args()

    with open("config.local.json") as f:
        cfg = json.load(f)

    ib = IB()
    ib.connect(cfg["tws_host"], cfg["tws_port"],
               clientId=cfg["client_id"] + 25, timeout=cfg["connect_timeout"])

    tickers = {}
    for sym, exch, label in WATCHLIST:
        c = Stock(sym, exch, "USD")
        try:
            ib.qualifyContracts(c)
            t = ib.reqMktData(c, genericTickList="225", snapshot=False)
            tickers[sym] = (t, label)
        except Exception as e:
            print(f"  ✗ {sym}: {e}", file=sys.stderr)

    print(f"MOC Scanner: {len(tickers)} symbols subscribed", file=sys.stderr)
    print(f"Interval: {args.interval}s | Duration: {args.duration}s", file=sys.stderr)

    start = time.time()
    cycle = 0

    try:
        while time.time() - start < args.duration:
            ib.sleep(args.interval)
            cycle += 1
            now = datetime.now().strftime("%H:%M:%S")

            if args.json:
                snapshot = {"time": now, "cycle": cycle, "symbols": {}}
                for sym in sorted(tickers):
                    t, label = tickers[sym]
                    snapshot["symbols"][sym] = {
                        "label": label,
                        "last": t.last if t.last == t.last else None,
                        "bid": t.bid if t.bid == t.bid else None,
                        "ask": t.ask if t.ask == t.ask else None,
                        "auctionImbalance": t.auctionImbalance if t.auctionImbalance == t.auctionImbalance else None,
                        "auctionVolume": t.auctionVolume if t.auctionVolume == t.auctionVolume else None,
                        "auctionPrice": t.auctionPrice if t.auctionPrice == t.auctionPrice else None,
                    }
                print(json.dumps(snapshot))
                sys.stdout.flush()
            else:
                print(f"\n{'='*90}")
                print(f"  MOC IMBALANCE SCAN #{cycle} @ {now}")
                print(f"{'='*90}")
                print(f"{'Sym':<6} {'Sector':<18} {'Imbalance':>14} {'Auct Vol':>12} {'Auct Px':>10} {'Last':>10} {'Chg%':>8}")
                print("-" * 90)

                has_any = False
                for sym in sorted(tickers):
                    t, label = tickers[sym]
                    imb = t.auctionImbalance
                    avol = t.auctionVolume
                    apx = t.auctionPrice

                    # Format imbalance with direction
                    if imb is not None and imb == imb and imb != 0:
                        has_any = True
                        if imb > 0:
                            imb_s = f"+{imb:,.0f} BUY"
                        else:
                            imb_s = f"{imb:,.0f} SELL"
                    elif imb is not None and imb == imb:
                        imb_s = "0"
                    else:
                        imb_s = "---"

                    avol_s = f"{avol:,.0f}" if (avol is not None and avol == avol and avol >= 0) else "---"
                    apx_s = f"{apx:.2f}" if (apx is not None and apx == apx and apx > 0) else "---"
                    last_s = f"{t.last:.2f}" if (t.last is not None and t.last == t.last) else "---"

                    # Change % from close
                    close = t.close
                    if (close and close == close and close > 0
                            and t.last and t.last == t.last):
                        chg = (t.last - close) / close * 100
                        chg_s = f"{chg:+.2f}%"
                    else:
                        chg_s = "---"

                    print(f"{sym:<6} {label:<18} {imb_s:>14} {avol_s:>12} {apx_s:>10} {last_s:>10} {chg_s:>8}")

                if not has_any:
                    print(f"\n  ⏳ No non-zero imbalances yet (normal outside 3:45-4:00 PM ET)")

                # Summary line
                buy_count = 0
                sell_count = 0
                total_buy = 0
                total_sell = 0
                for sym in tickers:
                    t, _ = tickers[sym]
                    imb = t.auctionImbalance
                    if imb and imb == imb:
                        if imb > 0:
                            buy_count += 1
                            total_buy += imb
                        elif imb < 0:
                            sell_count += 1
                            total_sell += abs(imb)

                if buy_count or sell_count:
                    print(f"\n  📊 Summary: {buy_count} BUY vs {sell_count} SELL imbalances")
                    net = total_buy - total_sell
                    direction = "NET BUY" if net > 0 else "NET SELL"
                    print(f"  Net: {net:+,.0f} shares ({direction})")

    except KeyboardInterrupt:
        print("\nScanner stopped.", file=sys.stderr)
    finally:
        ib.disconnect()

if __name__ == "__main__":
    main()
