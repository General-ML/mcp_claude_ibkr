"""
Signal processing for MOC imbalance data.
Converts raw auction tick data into normalized, weighted trade signals.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Optional
import math, time


@dataclass
class TickSnapshot:
    """Single point-in-time reading for one symbol."""
    symbol: str
    timestamp: float
    imbalance: Optional[float] = None      # shares, +buy / -sell
    auction_volume: Optional[float] = None
    auction_price: Optional[float] = None
    last: Optional[float] = None
    bid: Optional[float] = None
    ask: Optional[float] = None
    close: Optional[float] = None          # previous close

    @property
    def valid(self) -> bool:
        return (self.imbalance is not None
                and not math.isnan(self.imbalance)
                and self.imbalance != 0)

    @property
    def direction(self) -> str:
        if self.imbalance is None or math.isnan(self.imbalance):
            return "NONE"
        return "BUY" if self.imbalance > 0 else "SELL" if self.imbalance < 0 else "FLAT"

    @property
    def pct_change(self) -> Optional[float]:
        if (self.close and self.last and self.close > 0
                and not math.isnan(self.close) and not math.isnan(self.last)):
            return (self.last - self.close) / self.close * 100
        return None


@dataclass
class SignalScore:
    """Processed signal for one instrument."""
    instrument: str           # e.g. "MES"
    direction: str            # "BUY" | "SELL" | "NONE"
    score: float              # 0-1 confidence
    raw_imbalance: float      # total weighted imbalance shares
    contributing: list        # list of (symbol, imbalance, weight) tuples
    timestamp: float = 0.0

    @property
    def tradeable(self) -> bool:
        return self.direction != "NONE" and self.score > 0


class SignalProcessor:
    """
    Aggregates imbalance data from multiple ETFs into per-instrument trade signals.
    
    For each tradeable instrument (MES, MNQ, MCL, etc.), we:
    1. Collect imbalance from all ETFs that map to it
    2. Weight by configured importance
    3. Normalize into a 0-1 score
    4. Determine direction
    """

    def __init__(self, config: dict):
        self.signals_cfg = config["signals"]
        self.instruments_cfg = config["instruments"]
        self.risk_cfg = config["risk"]
        self.history: list[dict[str, TickSnapshot]] = []
        self._baseline_adv: dict[str, float] = {}

    def set_baseline_adv(self, sym: str, avg_daily_volume: float):
        """Set average daily volume for normalizing imbalance magnitude."""
        self._baseline_adv[sym] = avg_daily_volume

    def ingest(self, snapshots: dict[str, TickSnapshot]):
        """Add a new set of tick snapshots (one per symbol)."""
        self.history.append(snapshots)

    def compute_signals(self) -> list[SignalScore]:
        """
        Process latest snapshots into trade signals per instrument.
        
        Algorithm:
        1. For each instrument, find all ETFs that map to it
        2. For each ETF, normalize imbalance: imb / adv (or absolute if no ADV)
        3. Weight by config weight
        4. Sum weighted normalized imbalances
        5. Convert to score (sigmoid-like normalization)
        6. Direction = sign of sum
        """
        if not self.history:
            return []

        latest = self.history[-1]

        # Group ETFs by their target instrument
        instrument_inputs: dict[str, list[tuple[str, float, float]]] = {}
        for sym, cfg in self.signals_cfg.items():
            trade_instrument = cfg.get("trade")
            if not trade_instrument:
                continue
            snap = latest.get(sym)
            if not snap or not snap.valid:
                continue
            if trade_instrument not in instrument_inputs:
                instrument_inputs[trade_instrument] = []
            instrument_inputs[trade_instrument].append(
                (sym, snap.imbalance, cfg.get("weight", 1.0))
            )

        # Also compute index-level aggregate (sector signals influence MES)
        index_signals = self._compute_sector_aggregate(latest)

        results = []
        for instrument, inputs in instrument_inputs.items():
            weighted_sum = 0.0
            total_weight = 0.0
            contributing = []

            for sym, imb, weight in inputs:
                # Normalize by ADV if available
                adv = self._baseline_adv.get(sym, 1_000_000)  # default 1M
                normalized = imb / adv  # fraction of daily volume
                weighted_sum += normalized * weight
                total_weight += weight
                contributing.append((sym, imb, weight))

            if total_weight == 0:
                continue

            # Average weighted normalized imbalance
            avg_weighted = weighted_sum / total_weight

            # Convert to 0-1 score via sigmoid
            # Scale factor: 0.01 normalized imbalance (1% of ADV) → ~0.73 score
            score = 2 / (1 + math.exp(-100 * abs(avg_weighted))) - 1
            score = min(score, 1.0)

            direction = "BUY" if avg_weighted > 0 else "SELL" if avg_weighted < 0 else "NONE"

            results.append(SignalScore(
                instrument=instrument,
                direction=direction,
                score=score,
                raw_imbalance=weighted_sum,
                contributing=contributing,
                timestamp=time.time(),
            ))

        # Add index aggregate if strong enough
        if index_signals:
            results.extend(index_signals)

        # Sort by score descending
        results.sort(key=lambda s: s.score, reverse=True)
        return results

    def _compute_sector_aggregate(self, latest: dict[str, TickSnapshot]) -> list[SignalScore]:
        """
        Compute aggregate sector breadth signal.
        If >70% of sectors lean one way, that strengthens MES signal.
        """
        buy_count = 0
        sell_count = 0
        total = 0
        for sym, cfg in self.signals_cfg.items():
            if not cfg.get("trade"):  # sector-only ETFs
                snap = latest.get(sym)
                if snap and snap.valid:
                    total += 1
                    if snap.imbalance > 0:
                        buy_count += 1
                    else:
                        sell_count += 1

        if total < 3:
            return []

        # Breadth score
        breadth = max(buy_count, sell_count) / total
        if breadth < 0.6:
            return []

        direction = "BUY" if buy_count > sell_count else "SELL"
        return [SignalScore(
            instrument="MES",
            direction=direction,
            score=breadth * 0.5,  # cap sector breadth contribution
            raw_imbalance=buy_count - sell_count,
            contributing=[(f"BREADTH {buy_count}B/{sell_count}S/{total}T", 0, 1)],
            timestamp=time.time(),
        )]

    def get_latest_dashboard(self) -> str:
        """Return a formatted string of the latest state for logging."""
        if not self.history:
            return "No data yet"

        latest = self.history[-1]
        lines = []
        for sym in sorted(latest):
            snap = latest[sym]
            dir_s = snap.direction
            imb_s = f"{snap.imbalance:+,.0f}" if snap.valid else "---"
            pct = snap.pct_change
            pct_s = f"{pct:+.2f}%" if pct is not None else "---"
            lines.append(f"  {sym:<6} {imb_s:>14} {dir_s:<5} {pct_s:>8}")

        return "\n".join(lines)
