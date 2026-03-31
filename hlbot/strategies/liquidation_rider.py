from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import dataclass, field

import structlog

from hlbot.config import settings
from hlbot.data import db
from hlbot.data.models import (
    LiquidationEvent,
    Signal,
    SignalSource,
    Side,
)

log = structlog.get_logger()

# Cascade detection parameters
CASCADE_VOLUME_THRESHOLD = 100_000  # USD volume in window to consider cascade
CASCADE_WINDOW = 60  # seconds
CASCADE_TRADE_COUNT_MIN = 10  # minimum trades in window
CASCADE_PRICE_MOVE_MIN = 0.005  # 0.5% minimum price move

# Post-cascade mean reversion parameters
REVERSION_COOLDOWN = 30  # seconds after cascade peak to wait
REVERSION_CONFIDENCE_BASE = 0.55

# Pre-cascade parameters
LIQUIDATION_PROXIMITY_PCT = 0.02  # 2% from liquidation price


@dataclass
class CascadeState:
    start_time: float = 0.0
    direction: str = ""  # "down" or "up"
    volume_usd: float = 0.0
    trade_count: int = 0
    start_price: float = 0.0
    peak_price: float = 0.0
    last_trade_time: float = 0.0
    is_active: bool = False
    exhausted: bool = False


class LiquidationRider:
    """Trades around liquidation cascade events."""

    def __init__(self) -> None:
        self._pending_signals: list[Signal] = []
        self._cascade_states: dict[str, CascadeState] = defaultdict(CascadeState)
        self._trade_windows: dict[str, list[dict]] = defaultdict(list)
        self._liquidatable_positions: list[dict] = []
        self._mid_prices: dict[str, float] = {}

    async def initialize(self) -> None:
        log.info("liquidation_rider_initialized")

    def update_prices(self, mids: dict[str, float]) -> None:
        self._mid_prices = mids

    async def check_liquidatable(self, liquidatable_data: list[dict]) -> None:
        """Process liquidatable accounts to build a heat map of nearby liquidations."""
        self._liquidatable_positions = []

        if not isinstance(liquidatable_data, list):
            return

        for entry in liquidatable_data:
            if not isinstance(entry, dict):
                continue
            positions = entry.get("assetPositions", [])
            for pos_data in positions:
                pos = pos_data.get("position", {}) if isinstance(pos_data, dict) else {}
                coin = pos.get("coin", "")
                szi = float(pos.get("szi", 0))
                liq_px = pos.get("liquidationPx")

                if not coin or szi == 0 or not liq_px:
                    continue

                liq_px = float(liq_px)
                current_price = self._mid_prices.get(coin, 0)
                if current_price == 0:
                    continue

                distance_pct = abs(current_price - liq_px) / current_price
                notional = abs(szi) * current_price
                side_being_liquidated = Side.BUY if szi > 0 else Side.SELL

                self._liquidatable_positions.append({
                    "coin": coin,
                    "side": side_being_liquidated.value,
                    "size_usd": notional,
                    "liquidation_price": liq_px,
                    "current_price": current_price,
                    "distance_pct": distance_pct,
                })

        if self._liquidatable_positions:
            # Sort by proximity
            close_positions = [p for p in self._liquidatable_positions if p["distance_pct"] < 0.05]
            if close_positions:
                log.info(
                    "liquidatable_positions",
                    total=len(self._liquidatable_positions),
                    close=len(close_positions),
                )

    async def on_trade(self, trade_data: dict) -> None:
        """Detect liquidation flow from trade stream patterns."""
        trades = trade_data if isinstance(trade_data, list) else [trade_data]

        for trade in trades:
            coin = trade.get("coin", "")
            if not coin:
                continue

            price = float(trade.get("px", 0))
            size = float(trade.get("sz", 0))
            size_usd = price * size
            ts = trade.get("time", time.time() * 1000) / 1000
            trade_side = trade.get("side", "").lower()

            # Add to rolling window
            self._trade_windows[coin].append({
                "price": price,
                "size_usd": size_usd,
                "side": trade_side,
                "timestamp": ts,
            })

            # Prune old entries
            cutoff = time.time() - CASCADE_WINDOW * 2
            self._trade_windows[coin] = [
                t for t in self._trade_windows[coin] if t["timestamp"] > cutoff
            ]

            # Check for cascade patterns
            await self._detect_cascade(coin)

    async def _detect_cascade(self, asset: str) -> None:
        """Analyze recent trade flow for cascade patterns."""
        now = time.time()
        window = [t for t in self._trade_windows.get(asset, []) if t["timestamp"] > now - CASCADE_WINDOW]

        if len(window) < CASCADE_TRADE_COUNT_MIN:
            return

        total_volume = sum(t["size_usd"] for t in window)
        if total_volume < CASCADE_VOLUME_THRESHOLD:
            return

        # Determine dominant direction
        sell_volume = sum(t["size_usd"] for t in window if t["side"] == "a")  # "A" = sell/ask side
        buy_volume = total_volume - sell_volume
        direction = "down" if sell_volume > buy_volume * 1.5 else "up" if buy_volume > sell_volume * 1.5 else ""

        if not direction:
            return

        # Check price move
        first_price = window[0]["price"]
        last_price = window[-1]["price"]
        price_move = (last_price - first_price) / first_price

        if abs(price_move) < CASCADE_PRICE_MOVE_MIN:
            return

        state = self._cascade_states[asset]

        if not state.is_active:
            # New cascade detected
            state.start_time = window[0]["timestamp"]
            state.direction = direction
            state.volume_usd = total_volume
            state.trade_count = len(window)
            state.start_price = first_price
            state.peak_price = last_price
            state.last_trade_time = now
            state.is_active = True
            state.exhausted = False

            # Log liquidation event
            liq_side = Side.BUY if direction == "down" else Side.SELL
            event = LiquidationEvent(
                asset=asset,
                side=liq_side,
                size_usd=total_volume,
                price=last_price,
            )
            await db.insert_liquidation_event(event)

            log.warning(
                "cascade_detected",
                asset=asset,
                direction=direction,
                volume_usd=round(total_volume),
                price_move_pct=round(price_move * 100, 2),
                trades=len(window),
            )
        else:
            # Update existing cascade
            state.volume_usd = total_volume
            state.trade_count = len(window)
            state.peak_price = last_price
            state.last_trade_time = now

        # Check if cascade is exhausting (volume declining)
        half_window = [t for t in window if t["timestamp"] > now - CASCADE_WINDOW / 2]
        recent_volume = sum(t["size_usd"] for t in half_window)
        if recent_volume < total_volume * 0.3:
            # Volume dropping off — cascade exhausting
            if state.is_active and not state.exhausted:
                state.exhausted = True
                log.info("cascade_exhausting", asset=asset, direction=direction)
                await self._generate_reversion_signal(asset, state)

    async def _generate_reversion_signal(self, asset: str, state: CascadeState) -> None:
        """Generate a mean-reversion signal after cascade exhaustion."""
        # Fade the cascade: go opposite direction
        if state.direction == "down":
            side = Side.BUY  # Buy after sell cascade
        else:
            side = Side.SELL  # Sell after buy cascade

        price_move = abs(state.peak_price - state.start_price) / state.start_price
        volume_factor = min(state.volume_usd / 500_000, 1.5)
        confidence = min(REVERSION_CONFIDENCE_BASE + price_move * 2 + volume_factor * 0.1, 0.8)

        suggested_size = max(
            settings.min_order_notional,
            settings.bankroll * settings.max_position_pct * 0.7,  # slightly smaller for reversion
        )

        signal = Signal(
            source=SignalSource.LIQUIDATION_RIDER,
            asset=asset,
            side=side,
            confidence=round(confidence, 3),
            suggested_size_usd=round(suggested_size, 2),
            reason=f"Cascade exhaustion on {asset}: {state.direction} cascade "
                   f"({state.volume_usd:,.0f} USD volume, {price_move*100:.1f}% move). "
                   f"Fading with {side.value}.",
            metadata={
                "cascade_direction": state.direction,
                "cascade_volume": state.volume_usd,
                "cascade_trades": state.trade_count,
                "price_move_pct": round(price_move * 100, 2),
                "start_price": state.start_price,
                "peak_price": state.peak_price,
            },
        )
        self._pending_signals.append(signal)
        await db.insert_signal(signal)

    async def evaluate_pre_cascade(self) -> list[Signal]:
        """Check if any liquidatable positions are close to triggering."""
        signals = []

        for pos in self._liquidatable_positions:
            if pos["distance_pct"] > LIQUIDATION_PROXIMITY_PCT:
                continue
            if pos["size_usd"] < 50_000:
                continue

            coin = pos["coin"]
            # If large position is about to be liquidated, ride the expected cascade
            # Long liquidation → price will drop → short
            # Short liquidation → price will rise → long
            if pos["side"] == "buy":
                side = Side.SELL
            else:
                side = Side.BUY

            confidence = min(0.4 + (pos["size_usd"] / 1_000_000) * 0.2, 0.7)
            suggested_size = max(
                settings.min_order_notional,
                settings.bankroll * settings.max_position_pct * 0.5,
            )

            signal = Signal(
                source=SignalSource.LIQUIDATION_RIDER,
                asset=coin,
                side=side,
                confidence=round(confidence, 3),
                suggested_size_usd=round(suggested_size, 2),
                reason=f"Large {pos['side']} position (${pos['size_usd']:,.0f}) on {coin} "
                       f"is {pos['distance_pct']*100:.1f}% from liquidation. "
                       f"Anticipating cascade.",
                metadata={
                    "liquidation_price": pos["liquidation_price"],
                    "current_price": pos["current_price"],
                    "position_size_usd": pos["size_usd"],
                    "distance_pct": pos["distance_pct"],
                },
            )
            signals.append(signal)
            self._pending_signals.append(signal)
            await db.insert_signal(signal)

        return signals

    async def get_signals(self) -> list[Signal]:
        signals = self._pending_signals.copy()
        self._pending_signals.clear()
        return signals

    def reset_cascade(self, asset: str) -> None:
        """Reset cascade state for an asset after acting on it."""
        self._cascade_states[asset] = CascadeState()
