#!/usr/bin/env python3
"""
MCL Bounce Catcher — Support Rejection Algo
============================================
Persistent daemon that connects to IB streaming data and catches
support rejections with sub-second latency.

Strategy:
- Watches MCLJ6 tick-by-tick
- Detects when price enters a support zone
- Waits for rejection (bounce off support with momentum)
- Places limit buy just above the rejection candle
- Manages position with trailing stop + profit targets

Usage:
    ./venv/bin/python3 moc_algo/bounce_catcher.py [--dry-run] [--notify]
"""

import asyncio
import argparse
import json
import logging
import math
import os
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

# Fix for Python 3.14
asyncio.set_event_loop(asyncio.new_event_loop())

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "bin"))
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("bounce")

from ib_insync import IB, Future, LimitOrder, StopOrder, MarketOrder
from ib_connect import _load_config


# ── Configuration ──────────────────────────────────────────────

@dataclass
class AlgoConfig:
    """Tunable parameters for the bounce catcher."""

    # Contract
    symbol: str = "MCL"
    local_symbol: str = "MCLJ6"
    exchange: str = "NYMEX"
    multiplier: float = 100.0  # $100 per point for MCL

    # Account
    account: str = "U21035911"
    max_position: int = 3  # max total MCL lots
    lot_size: int = 1

    # Support zones (price levels to watch for rejection)
    support_zones: list = field(default_factory=lambda: [
        {"level": 85.50, "width": 0.50, "label": "session_low"},
        {"level": 84.00, "width": 0.50, "label": "deep_support"},
        {"level": 82.00, "width": 0.50, "label": "stop_zone"},
    ])

    # Rejection detection
    rejection_lookback: int = 30       # seconds of price history to analyze
    min_bounce_magnitude: float = 0.30  # minimum $0.30 bounce off support
    min_bounce_speed: float = 0.10      # min $/sec bounce speed
    touch_threshold: float = 0.20       # within $0.20 of support = "touching"

    # Order management
    entry_offset: float = 0.05   # buy limit this far above rejection low
    stop_distance: float = 1.50  # initial stop $1.50 below entry
    trail_after_profit: float = 2.00  # start trailing after $2 profit
    trail_distance: float = 1.00      # trail stop $1 behind

    # Profit targets
    targets: list = field(default_factory=lambda: [
        {"price": 92.00, "qty": 1},
        {"price": 95.00, "qty": 1},
    ])

    # Timing
    tick_interval: float = 0.0  # 0 = process every tick
    cooldown_after_entry: float = 60.0  # don't re-enter for 60s after a fill
    cooldown_after_stop: float = 120.0  # don't re-enter for 120s after stopped out

    # Safety
    max_loss_per_trade: float = 200.0  # $200 max loss per lot
    max_daily_loss: float = 500.0      # $500 max daily loss, then stop
    dry_run: bool = False


# ── Price Tracker ──────────────────────────────────────────────

@dataclass
class Tick:
    time: float  # unix timestamp
    price: float
    bid: float
    ask: float


class PriceTracker:
    """Rolling window of recent ticks for pattern detection."""

    def __init__(self, lookback_seconds: int = 60):
        self.lookback = lookback_seconds
        self.ticks: deque[Tick] = deque(maxlen=5000)
        self.current: Tick | None = None

    def update(self, price: float, bid: float, ask: float) -> Tick:
        now = time.time()
        tick = Tick(time=now, price=price, bid=bid, ask=ask)
        self.ticks.append(tick)
        self.current = tick
        # Prune old ticks
        cutoff = now - self.lookback * 2
        while self.ticks and self.ticks[0].time < cutoff:
            self.ticks.popleft()
        return tick

    def recent(self, seconds: int | None = None) -> list[Tick]:
        """Get ticks from the last N seconds."""
        if not self.ticks:
            return []
        cutoff = time.time() - (seconds or self.lookback)
        return [t for t in self.ticks if t.time >= cutoff]

    def low(self, seconds: int | None = None) -> float | None:
        ticks = self.recent(seconds)
        return min(t.price for t in ticks) if ticks else None

    def high(self, seconds: int | None = None) -> float | None:
        ticks = self.recent(seconds)
        return max(t.price for t in ticks) if ticks else None


# ── Rejection Detector ─────────────────────────────────────────

@dataclass
class RejectionSignal:
    """A detected support rejection."""
    zone_label: str
    zone_level: float
    touch_price: float  # lowest price in the zone
    bounce_price: float  # current price after bounce
    bounce_magnitude: float
    bounce_speed: float  # $/sec
    confidence: float  # 0-1
    timestamp: float


class RejectionDetector:
    """Detects support zone rejections from streaming price data."""

    def __init__(self, config: AlgoConfig):
        self.config = config
        self.last_signal_time: dict[str, float] = {}  # per zone cooldown

    def check(self, tracker: PriceTracker) -> RejectionSignal | None:
        """Check if current price action shows a support rejection."""
        if not tracker.current:
            return None

        current = tracker.current.price
        recent = tracker.recent(self.config.rejection_lookback)
        if len(recent) < 5:  # need some history
            return None

        for zone in self.config.support_zones:
            level = zone["level"]
            width = zone["width"]
            label = zone["label"]

            # Skip stop zone — we don't buy there
            if label == "stop_zone":
                continue

            # Cooldown check
            last = self.last_signal_time.get(label, 0)
            if time.time() - last < 30:  # 30s cooldown per zone
                continue

            # Phase 1: Did price touch the zone?
            zone_top = level + self.config.touch_threshold
            zone_bottom = level - width

            recent_low = min(t.price for t in recent)
            if recent_low > zone_top:
                continue  # never touched the zone

            if recent_low < zone_bottom:
                continue  # broke through support — not a rejection

            # Phase 2: Is price bouncing?
            bounce = current - recent_low
            if bounce < self.config.min_bounce_magnitude:
                continue  # not enough bounce yet

            # Phase 3: Check bounce speed
            # Find the tick at the low point
            low_tick = min(recent, key=lambda t: t.price)
            elapsed = current - low_tick.price
            time_elapsed = time.time() - low_tick.time
            if time_elapsed <= 0:
                continue
            speed = elapsed / time_elapsed

            if speed < self.config.min_bounce_speed:
                continue  # too slow

            # Phase 4: Confidence scoring
            confidence = 0.0
            # Deeper touch = higher confidence
            if recent_low <= level:
                confidence += 0.3
            # Faster bounce = higher confidence
            if speed > self.config.min_bounce_speed * 2:
                confidence += 0.2
            # Bigger bounce = higher confidence
            if bounce > self.config.min_bounce_magnitude * 2:
                confidence += 0.2
            # Price now above zone = confirmed rejection
            if current > zone_top + 0.20:
                confidence += 0.3

            confidence = min(confidence, 1.0)

            if confidence >= 0.5:
                self.last_signal_time[label] = time.time()
                return RejectionSignal(
                    zone_label=label,
                    zone_level=level,
                    touch_price=recent_low,
                    bounce_price=current,
                    bounce_magnitude=bounce,
                    bounce_speed=speed,
                    confidence=confidence,
                    timestamp=time.time(),
                )

        return None


# ── Position Manager ───────────────────────────────────────────

class PositionManager:
    """Tracks and manages positions, stops, and targets."""

    def __init__(self, ib: IB, config: AlgoConfig, contract):
        self.ib = ib
        self.config = config
        self.contract = contract
        self.daily_pnl: float = 0.0
        self.last_entry_time: float = 0
        self.last_stop_time: float = 0
        self.active_stops: dict[int, float] = {}  # orderId -> stop price
        self.active_targets: dict[int, float] = {}  # orderId -> target price

    def current_position(self) -> int:
        """Get current position size from IB."""
        positions = self.ib.positions()
        for p in positions:
            if (p.contract.localSymbol == self.config.local_symbol
                    and p.account == self.config.account
                    and p.position != 0):
                return int(p.position)
        return 0

    def can_enter(self) -> tuple[bool, str]:
        """Check if we're allowed to enter a new position."""
        pos = self.current_position()
        if pos >= self.config.max_position:
            return False, f"max position {self.config.max_position} reached (current: {pos})"

        now = time.time()
        if now - self.last_entry_time < self.config.cooldown_after_entry:
            remaining = self.config.cooldown_after_entry - (now - self.last_entry_time)
            return False, f"entry cooldown ({remaining:.0f}s remaining)"

        if now - self.last_stop_time < self.config.cooldown_after_stop:
            remaining = self.config.cooldown_after_stop - (now - self.last_stop_time)
            return False, f"stop cooldown ({remaining:.0f}s remaining)"

        if self.daily_pnl <= -self.config.max_daily_loss:
            return False, f"daily loss limit reached (${self.daily_pnl:.0f})"

        return True, "ok"

    def enter_long(self, price: float, signal: RejectionSignal) -> bool:
        """Place a limit buy order on support rejection."""
        can, reason = self.can_enter()
        if not can:
            log.warning(f"Cannot enter: {reason}")
            return False

        entry_price = round(signal.touch_price + self.config.entry_offset, 2)
        stop_price = round(entry_price - self.config.stop_distance, 2)

        log.info(f"🎯 ENTRY SIGNAL: {signal.zone_label} rejection")
        log.info(f"   Touch: ${signal.touch_price:.2f} → Bounce: ${signal.bounce_price:.2f}")
        log.info(f"   Magnitude: ${signal.bounce_magnitude:.2f} | Speed: ${signal.bounce_speed:.2f}/s")
        log.info(f"   Confidence: {signal.confidence:.0%}")
        log.info(f"   Entry: ${entry_price:.2f} | Stop: ${stop_price:.2f}")

        if self.config.dry_run:
            log.info("   [DRY RUN] — no order placed")
            return True

        # Place market buy (support rejection is time-sensitive)
        order = MarketOrder(
            action="BUY",
            totalQuantity=self.config.lot_size,
            account=self.config.account,
            outsideRth=True,
            tif="GTC",
        )
        trade = self.ib.placeOrder(self.contract, order)
        self.ib.sleep(2)
        log.info(f"   Order: {trade.orderStatus.status} (id={trade.order.orderId})")

        if trade.orderStatus.status in ("Filled", "Submitted", "PreSubmitted"):
            self.last_entry_time = time.time()

            # Place stop
            stop = StopOrder(
                action="SELL",
                totalQuantity=self.config.lot_size,
                auxPrice=stop_price,
                account=self.config.account,
                outsideRth=True,
                tif="GTC",
            )
            stop_trade = self.ib.placeOrder(self.contract, stop)
            self.ib.sleep(1)
            log.info(f"   Stop placed @ ${stop_price:.2f}: {stop_trade.orderStatus.status}")

            return True

        return False

    def update_trailing_stops(self, current_price: float):
        """Trail stops up as price moves in our favor."""
        pos = self.current_position()
        if pos <= 0:
            return

        # Check existing stops
        for trade in self.ib.trades():
            if (trade.contract.localSymbol == self.config.local_symbol
                    and trade.order.action == "SELL"
                    and trade.order.orderType == "STP"
                    and trade.orderStatus.status in ("PreSubmitted", "Submitted")):

                current_stop = trade.order.auxPrice
                # Get average entry
                for p in self.ib.positions():
                    if (p.contract.localSymbol == self.config.local_symbol
                            and p.account == self.config.account):
                        avg_entry = p.avgCost / self.config.multiplier
                        profit = current_price - avg_entry

                        if profit >= self.config.trail_after_profit:
                            new_stop = round(current_price - self.config.trail_distance, 2)
                            if new_stop > current_stop:
                                trade.order.auxPrice = new_stop
                                self.ib.placeOrder(trade.contract, trade.order)
                                log.info(f"📈 Trailing stop: ${current_stop:.2f} → ${new_stop:.2f} (price: ${current_price:.2f})")


# ── Notification Helper ────────────────────────────────────────

def notify(message: str, webhook_url: str | None = None):
    """Send notification via Discord webhook if configured."""
    log.info(f"📢 {message}")
    if webhook_url:
        try:
            import urllib.request
            data = json.dumps({"content": message}).encode()
            req = urllib.request.Request(
                webhook_url,
                data=data,
                headers={"Content-Type": "application/json"},
            )
            urllib.request.urlopen(req, timeout=5)
        except Exception as e:
            log.warning(f"Webhook failed: {e}")


# ── Main Loop ──────────────────────────────────────────────────

class BounceCatcher:
    """Main algo controller."""

    def __init__(self, config: AlgoConfig, webhook_url: str | None = None):
        self.config = config
        self.webhook_url = webhook_url
        self.ib = IB()
        self.tracker = PriceTracker(lookback_seconds=config.rejection_lookback * 2)
        self.detector = RejectionDetector(config)
        self.manager: PositionManager | None = None
        self.contract = None
        self.running = False
        self.tick_count = 0
        self.last_status_time = 0

    def connect(self):
        cfg = _load_config()
        self.ib.connect(cfg["tws_host"], cfg["tws_port"], clientId=7, timeout=15)
        log.info("Connected to IB")

        dets = self.ib.reqContractDetails(
            Future(symbol=self.config.symbol, exchange=self.config.exchange,
                   localSymbol=self.config.local_symbol)
        )
        if not dets:
            raise RuntimeError(f"Contract {self.config.local_symbol} not found")
        self.contract = dets[0].contract
        self.manager = PositionManager(self.ib, self.config, self.contract)
        log.info(f"Contract: {self.contract.localSymbol} mult={self.contract.multiplier}")

    def on_pending_ticker(self, ticker):
        """Called on every streaming tick update."""
        bid = ticker.bid if ticker.bid and not math.isnan(ticker.bid) else 0
        ask = ticker.ask if ticker.ask and not math.isnan(ticker.ask) else 0
        last = ticker.last if ticker.last and not math.isnan(ticker.last) else 0

        price = last if last > 0 else (bid + ask) / 2 if (bid > 0 and ask > 0) else 0
        if price <= 0:
            return

        self.tick_count += 1
        self.tracker.update(price, bid, ask)

        # Check for rejection
        signal = self.detector.check(self.tracker)
        if signal:
            msg = (f"🎯 REJECTION DETECTED: {signal.zone_label} "
                   f"| touch ${signal.touch_price:.2f} → bounce ${signal.bounce_price:.2f} "
                   f"| conf {signal.confidence:.0%}")
            notify(msg, self.webhook_url)
            self.manager.enter_long(price, signal)

        # Update trailing stops every tick
        self.manager.update_trailing_stops(price)

        # Status update every 30s
        now = time.time()
        if now - self.last_status_time >= 30:
            self.last_status_time = now
            pos = self.manager.current_position()
            low = self.tracker.low(30) or 0
            high = self.tracker.high(30) or 0
            log.info(
                f"📊 ${price:.2f} (30s: L${low:.2f} H${high:.2f}) "
                f"| pos={pos} | ticks={self.tick_count}"
            )

    def run(self):
        """Start the algo."""
        self.connect()
        self.running = True

        pos = self.manager.current_position()
        log.info(f"Starting bounce catcher | pos={pos} | max={self.config.max_position}")
        log.info(f"Support zones: {[z['level'] for z in self.config.support_zones]}")
        log.info(f"Dry run: {self.config.dry_run}")

        notify(
            f"🤖 Bounce Catcher ONLINE | MCLJ6 | pos={pos} | "
            f"supports={[z['level'] for z in self.config.support_zones]} | "
            f"dry_run={self.config.dry_run}",
            self.webhook_url,
        )

        # Subscribe to streaming market data
        ticker = self.ib.reqMktData(self.contract)
        ticker.updateEvent += self.on_pending_ticker

        # Run event loop
        def shutdown(sig, frame):
            log.info("Shutting down...")
            self.running = False
            self.ib.disconnect()
            sys.exit(0)

        signal.signal(signal.SIGINT, shutdown)
        signal.signal(signal.SIGTERM, shutdown)

        try:
            while self.running:
                self.ib.sleep(0.1)  # process IB events
        except KeyboardInterrupt:
            shutdown(None, None)


# ── CLI ────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="MCL Bounce Catcher")
    parser.add_argument("--dry-run", action="store_true", help="Log signals but don't trade")
    parser.add_argument("--notify", action="store_true", help="Send Discord webhook notifications")
    parser.add_argument("--max-pos", type=int, default=3, help="Max position size")
    parser.add_argument("--support", type=float, nargs="+", help="Override support levels")
    args = parser.parse_args()

    config = AlgoConfig(dry_run=args.dry_run, max_position=args.max_pos)

    if args.support:
        config.support_zones = [
            {"level": s, "width": 0.50, "label": f"custom_{s}"}
            for s in args.support
        ]

    webhook = None
    if args.notify:
        wh_path = Path(__file__).resolve().parent.parent / "market-alerts" / "webhook_url.txt"
        if wh_path.exists():
            webhook = wh_path.read_text().strip()

    algo = BounceCatcher(config, webhook_url=webhook)
    algo.run()


if __name__ == "__main__":
    main()
