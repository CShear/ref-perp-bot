from __future__ import annotations

import time
from collections import defaultdict

import structlog

from hlbot.config import settings
from hlbot.data import db
from hlbot.data.models import (
    FundingSnapshot,
    Signal,
    SignalSource,
    Side,
)

log = structlog.get_logger()

# Hourly funding rate threshold to consider "extreme" (0.01% = ~87% APR)
FUNDING_THRESHOLD = 0.0001
# Higher threshold for higher confidence
HIGH_FUNDING_THRESHOLD = 0.0003  # ~263% APR
# Maximum funding rate to accept — beyond this, the asset is likely in a death
# spiral and trading losses overwhelm funding income.  Data shows 400%+ APR
# trades had 26% win rate and -$73 total loss.  250% APR cap sits in the sweet
# spot where 100-200% APR trades had 73% WR and +$40 total.
MAX_FUNDING_RATE = 0.000285  # ~250% APR
# Maximum confidence from funding alone
MAX_CONFIDENCE = 0.70
# Momentum penalty: if price moved >1% in direction causing the funding extreme
MOMENTUM_PENALTY = 0.3
# Price movement threshold for momentum filter
MOMENTUM_THRESHOLD = 0.01


class FundingSniper:
    """Harvests funding rate payments during extreme rate periods."""

    def __init__(self) -> None:
        self._pending_signals: list[Signal] = []
        self._pending_momentum_signals: list[Signal] = []
        self._asset_ctx: dict[str, dict] = {}
        self._predicted_fundings: dict[str, float] = {}
        self._price_history: dict[str, list[tuple[float, float]]] = defaultdict(list)
        self._active_funding_positions: set[str] = set()  # assets with active funding trades

    async def initialize(self) -> None:
        log.info("funding_sniper_initialized")

    def on_funding_update(self, asset: str, ctx: dict) -> None:
        """Called when activeAssetCtx updates from WebSocket."""
        self._asset_ctx[asset] = ctx

        # Track price for momentum filter
        mark_px = float(ctx.get("markPx", 0))
        if mark_px > 0:
            now = time.time()
            self._price_history[asset].append((now, mark_px))
            # Keep only last 2 hours
            cutoff = now - 7200
            self._price_history[asset] = [
                (t, p) for t, p in self._price_history[asset] if t > cutoff
            ]

    async def update_predicted_fundings(self, predicted: list[dict]) -> None:
        """Update predicted funding rates from executor query."""
        for item in predicted:
            coin = item.get("coin", "")
            rate = item.get("predicted_rate", 0)
            if coin:
                self._predicted_fundings[coin] = rate

    async def evaluate_opportunities(self, mids: dict[str, float]) -> list[Signal]:
        """Evaluate all assets for funding harvesting opportunities.

        Checks ALL assets with predicted funding data, not just tracked assets.
        This is key for finding extreme rates across the full Hyperliquid universe.
        """
        signals = []

        # Evaluate all assets with predicted funding data (229+ assets)
        candidate_assets = set(self._predicted_fundings.keys())
        # Also include tracked assets that may have WS ctx data
        candidate_assets.update(settings.tracked_asset_list)

        for asset in candidate_assets:
            ctx = self._asset_ctx.get(asset)  # May be None for non-tracked assets
            predicted_rate = self._predicted_fundings.get(asset, 0)

            current_funding = float(ctx.get("funding", 0)) if ctx else 0.0
            open_interest = float(ctx.get("openInterest", 0)) if ctx else 0.0
            mark_price = float(ctx.get("markPx", 0)) if ctx else mids.get(asset, 0)
            oracle_price = float(ctx.get("oraclePx", 0)) if ctx else 0.0

            # Use predicted rate if available, otherwise current
            rate = predicted_rate if predicted_rate != 0 else current_funding

            # Check if rate is extreme enough
            if abs(rate) < FUNDING_THRESHOLD:
                continue

            # Extreme rates: too risky for funding harvesting, but generate
            # momentum paper trades to test going WITH the trend.
            # Positive funding (longs heavy) → price pumping → go LONG with momentum
            # Negative funding (shorts heavy) → price dumping → go SHORT with momentum
            if abs(rate) > MAX_FUNDING_RATE:
                annual_rate = rate * 24 * 365 * 100
                momentum_side = Side.BUY if rate > 0 else Side.SELL
                momentum_signal = Signal(
                    source=SignalSource.MOMENTUM_FUNDING,
                    asset=asset,
                    side=momentum_side,
                    confidence=0.50,
                    suggested_size_usd=float(settings.min_order_notional),
                    reason=f"Momentum on {asset}: {rate*100:.4f}%/hr (~{annual_rate:.0f}% APR). "
                           f"{'Longing' if momentum_side == Side.BUY else 'Shorting'} with trend "
                           f"(paper only).",
                    metadata={
                        "funding_rate": current_funding,
                        "predicted_rate": predicted_rate,
                        "mark_price": mark_price,
                        "annual_rate_pct": round(annual_rate, 1),
                    },
                )
                self._pending_momentum_signals.append(momentum_signal)
                await db.insert_signal(momentum_signal)
                log.info(
                    "momentum_opportunity",
                    asset=asset,
                    rate_pct=f"{rate*100:.4f}%",
                    annual_pct=f"{annual_rate:.0f}%",
                    side=momentum_side.value,
                )
                continue

            # Log snapshot only for assets with noteworthy rates (saves DB space)
            snap = FundingSnapshot(
                asset=asset,
                funding_rate=current_funding,
                predicted_rate=predicted_rate,
                open_interest=open_interest,
                mark_price=mark_price,
                oracle_price=oracle_price,
            )
            await db.insert_funding_snapshot(snap)

            # Determine signal direction
            # Positive funding = longs pay shorts → go short to collect
            # Negative funding = shorts pay longs → go long to collect
            if rate > 0:
                side = Side.SELL
            else:
                side = Side.BUY

            # Calculate confidence based on magnitude
            magnitude = abs(rate)
            if magnitude >= HIGH_FUNDING_THRESHOLD:
                confidence = MAX_CONFIDENCE
            else:
                # Linear scale from threshold to high threshold
                ratio = (magnitude - FUNDING_THRESHOLD) / (HIGH_FUNDING_THRESHOLD - FUNDING_THRESHOLD)
                confidence = 0.4 + ratio * (MAX_CONFIDENCE - 0.4)
                confidence = min(confidence, MAX_CONFIDENCE)

            # Apply momentum filter
            momentum_penalty = self._check_momentum(asset, side)
            confidence -= momentum_penalty

            if confidence < 0.3:
                continue

            # Skip if we already have a funding position in this asset
            if asset in self._active_funding_positions:
                continue

            # Flat position sizing — data shows $10 positions had 69.5% WR
            # while larger positions (scaled by magnitude) had 25% WR.
            # The scaling put bigger bets on more extreme (worse) rates.
            suggested_size = float(settings.min_order_notional)

            # Annualized rate for the reason string
            annual_rate = rate * 24 * 365 * 100

            signal = Signal(
                source=SignalSource.FUNDING_SNIPER,
                asset=asset,
                side=side,
                confidence=round(confidence, 3),
                suggested_size_usd=round(suggested_size, 2),
                reason=f"Funding extreme on {asset}: {rate*100:.4f}%/hr (~{annual_rate:.0f}% APR). "
                       f"{'Shorting' if side == Side.SELL else 'Longing'} to collect."
                       f"{' [momentum penalized]' if momentum_penalty > 0 else ''}",
                metadata={
                    "funding_rate": current_funding,
                    "predicted_rate": predicted_rate,
                    "open_interest": open_interest,
                    "mark_price": mark_price,
                    "oracle_price": oracle_price,
                    "annual_rate_pct": round(annual_rate, 1),
                    "momentum_penalty": round(momentum_penalty, 3),
                },
            )
            signals.append(signal)
            self._pending_signals.append(signal)
            await db.insert_signal(signal)

            log.info(
                "funding_opportunity",
                asset=asset,
                rate_pct=f"{rate*100:.4f}%",
                annual_pct=f"{annual_rate:.0f}%",
                side=side.value,
                confidence=round(confidence, 3),
            )

        return signals

    def _check_momentum(self, asset: str, intended_side: Side) -> float:
        """Check if recent price momentum is adverse to our intended position.

        If price is trending in the direction that CAUSED the funding extreme
        (i.e., up for positive funding / down for negative funding),
        that trend may continue and hurt our position.
        """
        history = self._price_history.get(asset, [])
        if len(history) < 2:
            return 0.0

        # Compare current price to price 1 hour ago
        now = time.time()
        hour_ago_prices = [p for t, p in history if now - t > 3000 and now - t < 7200]
        if not hour_ago_prices:
            return 0.0

        old_price = hour_ago_prices[0]
        current_price = history[-1][1]
        pct_change = (current_price - old_price) / old_price

        # If we want to SHORT (collect positive funding) but price is RISING strongly
        # → momentum is adverse
        if intended_side == Side.SELL and pct_change > MOMENTUM_THRESHOLD:
            return MOMENTUM_PENALTY

        # If we want to LONG (collect negative funding) but price is FALLING strongly
        # → momentum is adverse
        if intended_side == Side.BUY and pct_change < -MOMENTUM_THRESHOLD:
            return MOMENTUM_PENALTY

        return 0.0

    def mark_position_active(self, asset: str) -> None:
        self._active_funding_positions.add(asset)

    def mark_position_closed(self, asset: str) -> None:
        self._active_funding_positions.discard(asset)

    async def get_signals(self) -> list[Signal]:
        signals = self._pending_signals.copy()
        self._pending_signals.clear()
        return signals

    async def get_momentum_signals(self) -> list[Signal]:
        """Return momentum signals for paper trading only."""
        signals = self._pending_momentum_signals.copy()
        self._pending_momentum_signals.clear()
        return signals
