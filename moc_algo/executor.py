"""
Order execution engine for MOC algo.
Handles position entry, stop management, and flatten-at-close logic.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Optional
import time, logging, math

from ib_insync import IB, Future, MarketOrder, StopOrder, Contract

log = logging.getLogger("moc_algo.executor")


@dataclass
class AlgoPosition:
    """Tracks a single algo-managed position."""
    instrument: str
    direction: str          # "BUY" | "SELL"
    size: int
    entry_price: float
    entry_time: float
    stop_price: float
    signal_score: float
    contract: Contract
    order_id: Optional[int] = None
    stop_order_id: Optional[int] = None
    exit_price: Optional[float] = None
    exit_time: Optional[float] = None
    exit_reason: Optional[str] = None
    pnl: float = 0.0

    @property
    def is_open(self) -> bool:
        return self.exit_price is None

    def calc_pnl(self, current_price: float, multiplier: float) -> float:
        if self.direction == "BUY":
            return (current_price - self.entry_price) * multiplier * self.size
        else:
            return (self.entry_price - current_price) * multiplier * self.size


class Executor:
    """
    Manages order execution lifecycle.
    
    Modes:
    - dry_run=True: logs what would happen, no orders sent
    - dry_run=False: sends real orders to IB
    """

    def __init__(self, ib: IB, config: dict, account: str, dry_run: bool = True):
        self.ib = ib
        self.config = config
        self.account = account
        self.dry_run = dry_run
        self.positions: list[AlgoPosition] = []
        self.closed_positions: list[AlgoPosition] = []
        self._qualified_contracts: dict[str, Contract] = {}
        self._contract_details: dict[str, dict] = {}

    @property
    def open_positions(self) -> list[AlgoPosition]:
        return [p for p in self.positions if p.is_open]

    @property
    def total_unrealized_pnl(self) -> float:
        return sum(p.pnl for p in self.open_positions)

    async def pre_qualify_contracts(self):
        """
        Pre-qualify all tradeable futures contracts at startup.
        This avoids qualification latency at execution time.
        """
        instruments = self.config["instruments"]
        for sym, cfg in instruments.items():
            try:
                contract = Future(sym, exchange=cfg["exchange"], currency="USD")
                # Get front month
                details = await self.ib.reqContractDetailsAsync(contract)
                if details:
                    # Pick front month (first result, sorted by expiry)
                    front = min(details, key=lambda d: d.contract.lastTradeDateOrContractMonth)
                    qualified = front.contract
                    self.ib.qualifyContracts(qualified)
                    self._qualified_contracts[sym] = qualified
                    self._contract_details[sym] = {
                        "multiplier": float(front.contract.multiplier or cfg["multiplier"]),
                        "min_tick": front.minTick,
                        "expiry": front.contract.lastTradeDateOrContractMonth,
                        "con_id": front.contract.conId,
                    }
                    log.info(f"Qualified {sym}: {qualified.localSymbol} "
                             f"exp={front.contract.lastTradeDateOrContractMonth} "
                             f"conId={front.contract.conId}")
                else:
                    log.warning(f"No contract details for {sym}")
            except Exception as e:
                log.error(f"Failed to qualify {sym}: {e}")

    def can_open_position(self) -> bool:
        """Check if we can open another position within risk limits."""
        risk = self.config["risk"]
        if len(self.open_positions) >= risk["max_positions"]:
            log.info(f"Max positions ({risk['max_positions']}) reached")
            return False
        return True

    def enter_position(self, instrument: str, direction: str, score: float) -> Optional[AlgoPosition]:
        """
        Enter a position on the given instrument.
        
        Returns AlgoPosition if entered, None if skipped.
        """
        if not self.can_open_position():
            return None

        if instrument not in self._qualified_contracts:
            log.warning(f"No qualified contract for {instrument}")
            return None

        # Check if we already have a position in this instrument
        for p in self.open_positions:
            if p.instrument == instrument:
                log.info(f"Already positioned in {instrument}, skipping")
                return None

        contract = self._qualified_contracts[instrument]
        inst_cfg = self.config["instruments"][instrument]
        risk_cfg = self.config["risk"]

        size = risk_cfg["position_size"]
        multiplier = self._contract_details[instrument]["multiplier"]

        # Calculate stop distance from max per-position risk
        stop_risk = risk_cfg["per_position_stop_usd"]
        stop_points = stop_risk / (multiplier * size)

        if self.dry_run:
            # Use last known price from market data
            ticker = self.ib.reqMktData(contract, snapshot=True)
            self.ib.sleep(2)
            entry_price = ticker.last if (ticker.last and not math.isnan(ticker.last)) else ticker.close
            if not entry_price or math.isnan(entry_price):
                log.warning(f"No price available for {instrument}")
                return None

            if direction == "BUY":
                stop_price = entry_price - stop_points
            else:
                stop_price = entry_price + stop_points

            pos = AlgoPosition(
                instrument=instrument,
                direction=direction,
                size=size,
                entry_price=entry_price,
                entry_time=time.time(),
                stop_price=stop_price,
                signal_score=score,
                contract=contract,
            )
            self.positions.append(pos)
            log.info(f"[DRY RUN] {'LONG' if direction == 'BUY' else 'SHORT'} "
                     f"{size}× {contract.localSymbol} @ {entry_price:.2f} "
                     f"stop={stop_price:.2f} score={score:.2f}")
            return pos

        else:
            # LIVE execution
            action = "BUY" if direction == "BUY" else "SELL"
            order = MarketOrder(action, size)
            order.account = self.account
            order.transmit = True
            order.tif = "IOC"  # Immediate or cancel — we want fills NOW

            trade = self.ib.placeOrder(contract, order)
            self.ib.sleep(5)  # Wait for fill

            if trade.orderStatus.status == "Filled":
                fill_price = trade.orderStatus.avgFillPrice
                if direction == "BUY":
                    stop_price = fill_price - stop_points
                else:
                    stop_price = fill_price + stop_points

                # Place stop order
                stop_action = "SELL" if direction == "BUY" else "BUY"
                stop_order = StopOrder(stop_action, size, stop_price)
                stop_order.account = self.account
                stop_order.transmit = True
                stop_order.tif = "GTC"
                stop_trade = self.ib.placeOrder(contract, stop_order)

                pos = AlgoPosition(
                    instrument=instrument,
                    direction=direction,
                    size=size,
                    entry_price=fill_price,
                    entry_time=time.time(),
                    stop_price=stop_price,
                    signal_score=score,
                    contract=contract,
                    order_id=trade.order.orderId,
                    stop_order_id=stop_trade.order.orderId,
                )
                self.positions.append(pos)
                log.info(f"[LIVE] {'LONG' if direction == 'BUY' else 'SHORT'} "
                         f"{size}× {contract.localSymbol} @ {fill_price:.2f} "
                         f"stop={stop_price:.2f}")
                return pos
            else:
                log.error(f"Order not filled for {instrument}: {trade.orderStatus.status}")
                return None

    def update_pnl(self):
        """Update P&L for all open positions using current market data."""
        for pos in self.open_positions:
            ticker = self.ib.reqMktData(pos.contract, snapshot=True)
            self.ib.sleep(1)
            price = ticker.last if (ticker.last and not math.isnan(ticker.last)) else None
            if price:
                mult = self._contract_details[pos.instrument]["multiplier"]
                pos.pnl = pos.calc_pnl(price, mult)

    def flatten_all(self, reason: str = "scheduled_flatten"):
        """Close all open positions at market."""
        for pos in self.open_positions:
            self._close_position(pos, reason)

    def check_stops(self):
        """Check if any positions have hit their stops (for dry-run mode)."""
        if not self.dry_run:
            return  # Real stops are on IB

        for pos in self.open_positions:
            ticker = self.ib.reqMktData(pos.contract, snapshot=True)
            self.ib.sleep(1)
            price = ticker.last if (ticker.last and not math.isnan(ticker.last)) else None
            if not price:
                continue

            stopped = False
            if pos.direction == "BUY" and price <= pos.stop_price:
                stopped = True
            elif pos.direction == "SELL" and price >= pos.stop_price:
                stopped = True

            if stopped:
                self._close_position(pos, "stop_hit", price)

    def _close_position(self, pos: AlgoPosition, reason: str, price: float = None):
        """Close a single position."""
        if not pos.is_open:
            return

        if self.dry_run:
            if price is None:
                ticker = self.ib.reqMktData(pos.contract, snapshot=True)
                self.ib.sleep(1)
                price = ticker.last if (ticker.last and not math.isnan(ticker.last)) else pos.entry_price
            mult = self._contract_details[pos.instrument]["multiplier"]
            pos.exit_price = price
            pos.exit_time = time.time()
            pos.exit_reason = reason
            pos.pnl = pos.calc_pnl(price, mult)
            self.closed_positions.append(pos)
            log.info(f"[DRY RUN] CLOSED {pos.instrument} @ {price:.2f} "
                     f"reason={reason} pnl=${pos.pnl:+.2f}")
        else:
            # Cancel stop first
            if pos.stop_order_id:
                try:
                    self.ib.cancelOrder(pos.stop_order_id)
                except:
                    pass

            action = "SELL" if pos.direction == "BUY" else "BUY"
            order = MarketOrder(action, pos.size)
            order.account = self.account
            order.transmit = True
            order.tif = "IOC"

            trade = self.ib.placeOrder(pos.contract, order)
            self.ib.sleep(5)

            if trade.orderStatus.status == "Filled":
                fill_price = trade.orderStatus.avgFillPrice
                mult = self._contract_details[pos.instrument]["multiplier"]
                pos.exit_price = fill_price
                pos.exit_time = time.time()
                pos.exit_reason = reason
                pos.pnl = pos.calc_pnl(fill_price, mult)
                self.closed_positions.append(pos)
                log.info(f"[LIVE] CLOSED {pos.instrument} @ {fill_price:.2f} "
                         f"reason={reason} pnl=${pos.pnl:+.2f}")

    def get_summary(self) -> str:
        """Return formatted summary of all positions."""
        lines = ["=" * 60, "  MOC ALGO — POSITION SUMMARY", "=" * 60]

        if self.open_positions:
            lines.append("\nOPEN:")
            for p in self.open_positions:
                dir_s = "LONG" if p.direction == "BUY" else "SHORT"
                lines.append(f"  {p.instrument} {dir_s} {p.size}× @ {p.entry_price:.2f} "
                             f"stop={p.stop_price:.2f} pnl=${p.pnl:+.2f} "
                             f"score={p.signal_score:.2f}")

        if self.closed_positions:
            lines.append("\nCLOSED:")
            for p in self.closed_positions:
                dir_s = "LONG" if p.direction == "BUY" else "SHORT"
                lines.append(f"  {p.instrument} {dir_s} {p.size}× "
                             f"entry={p.entry_price:.2f} exit={p.exit_price:.2f} "
                             f"pnl=${p.pnl:+.2f} reason={p.exit_reason}")

        total_pnl = sum(p.pnl for p in self.closed_positions)
        total_pnl += sum(p.pnl for p in self.open_positions)
        lines.append(f"\nTOTAL P&L: ${total_pnl:+.2f}")
        lines.append("=" * 60)
        return "\n".join(lines)
