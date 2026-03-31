from __future__ import annotations

import time
from collections import defaultdict

import structlog

from hlbot.config import settings
from hlbot.data import db
from hlbot.data.models import CombinedSignal, Signal, Side

log = structlog.get_logger()

# Confidence boost when multiple sources agree
CONVERGENCE_BOOST = 0.1
# Minimum confidence to act on a signal
MIN_CONFIDENCE = 0.35
# Max correlated exposure (e.g., don't have >15% in highly correlated assets)
MAX_CORRELATED_EXPOSURE_PCT = 0.15

# Rough correlation groups for crypto
CORRELATION_GROUPS = {
    "large_cap": {"BTC", "ETH"},
    "l1_alt": {"SOL", "AVAX", "SUI"},
    "meme": {"DOGE", "WIF", "PEPE"},
    "hl_native": {"HYPE"},
    "l2": {"ARB"},
}


def _get_correlation_group(asset: str) -> str:
    for group, members in CORRELATION_GROUPS.items():
        if asset in members:
            return group
    return asset  # Unique group if not categorized


class SignalCombiner:
    """Merges signals from all strategies, resolves conflicts, and sizes positions."""

    def __init__(self, whale_tracker, funding_sniper, liquidation_rider) -> None:
        self._whale_tracker = whale_tracker
        self._funding_sniper = funding_sniper
        self._liquidation_rider = liquidation_rider
        self._recent_combined: list[CombinedSignal] = []
        self._recent_raw_signals: list[Signal] = []
        self._skipped_signals: list[CombinedSignal] = []

    async def combine(self, open_positions: list[dict] | None = None) -> list[CombinedSignal]:
        """Collect signals from all strategies and combine them."""
        open_positions = open_positions or []
        open_assets = {p["asset"] for p in open_positions}

        # Collect from all sources
        all_signals: list[Signal] = []

        if settings.whale_tracker_enabled:
            all_signals.extend(await self._whale_tracker.get_signals())
        if settings.funding_sniper_enabled:
            all_signals.extend(await self._funding_sniper.get_signals())
        if settings.liquidation_rider_enabled:
            all_signals.extend(await self._liquidation_rider.get_signals())

        if not all_signals:
            return []

        # Keep a copy for should_close_position checks
        self._recent_raw_signals = list(all_signals)

        # Group by asset
        by_asset: dict[str, list[Signal]] = defaultdict(list)
        for sig in all_signals:
            by_asset[sig.asset].append(sig)

        combined_signals: list[CombinedSignal] = []
        skipped_signals: list[CombinedSignal] = []

        for asset, signals in by_asset.items():
            # Skip if already have an open position
            if asset in open_assets:
                log.debug("signal_skipped_open_position", asset=asset, signals=len(signals))
                continue

            combined = self._merge_signals(asset, signals)
            if combined and combined.confidence >= MIN_CONFIDENCE:
                # Apply portfolio-level risk checks
                if self._check_portfolio_risk(combined, open_positions, combined_signals):
                    combined_signals.append(combined)
                else:
                    skipped_signals.append(combined)

        self._recent_combined = combined_signals
        self._skipped_signals = skipped_signals

        if combined_signals:
            log.info(
                "signals_combined",
                total_raw=len(all_signals),
                actionable=len(combined_signals),
                assets=[s.asset for s in combined_signals],
            )

        return combined_signals

    def get_skipped_signals(self) -> list[CombinedSignal]:
        """Return signals that passed confidence threshold but failed portfolio risk checks."""
        return list(self._skipped_signals)

    def _merge_signals(self, asset: str, signals: list[Signal]) -> CombinedSignal | None:
        """Merge multiple signals for the same asset."""
        if not signals:
            return None

        # Count directions
        buy_signals = [s for s in signals if s.side == Side.BUY]
        sell_signals = [s for s in signals if s.side == Side.SELL]

        # If all agree on direction
        if buy_signals and not sell_signals:
            side = Side.BUY
            agreeing = buy_signals
        elif sell_signals and not buy_signals:
            side = Side.SELL
            agreeing = sell_signals
        elif buy_signals and sell_signals:
            # Conflict: pick the higher-confidence side, but reduce confidence
            buy_conf = max(s.confidence for s in buy_signals)
            sell_conf = max(s.confidence for s in sell_signals)
            if buy_conf > sell_conf:
                side = Side.BUY
                agreeing = buy_signals
            else:
                side = Side.SELL
                agreeing = sell_signals
            # Conflict penalty
            for s in agreeing:
                s.confidence *= 0.7
            log.info(
                "signal_conflict",
                asset=asset,
                buy_signals=len(buy_signals),
                sell_signals=len(sell_signals),
            )
        else:
            return None

        # Base confidence = highest individual confidence
        base_confidence = max(s.confidence for s in agreeing)

        # Convergence boost for multiple sources
        unique_sources = len(set(s.source for s in agreeing))
        if unique_sources > 1:
            base_confidence = min(base_confidence + CONVERGENCE_BOOST * (unique_sources - 1), 0.95)

        # Size using modified Kelly-like approach
        size_usd = self._size_position(base_confidence, agreeing)

        return CombinedSignal(
            asset=asset,
            side=side,
            confidence=round(base_confidence, 3),
            size_usd=round(size_usd, 2),
            sources=agreeing,
            timestamp=time.time(),
        )

    def _size_position(self, confidence: float, signals: list[Signal]) -> float:
        """Size position based on confidence and signal strength.

        Uses a simplified Kelly-inspired approach:
        - Higher confidence → larger fraction of max position
        - Multiple agreeing sources → closer to max
        """
        max_size = settings.bankroll * settings.max_position_pct

        # Average suggested size from signals
        avg_suggested = sum(s.suggested_size_usd for s in signals) / len(signals)

        # Kelly-inspired fraction: scale by confidence squared (penalize low confidence)
        kelly_fraction = confidence ** 2
        kelly_size = max_size * kelly_fraction

        # Take the minimum of Kelly size and average suggestion
        size = min(kelly_size, avg_suggested, max_size)

        # Enforce minimum
        size = max(size, settings.min_order_notional)

        # Round to nearest dollar
        size = round(size)

        return float(size)

    def _check_portfolio_risk(
        self,
        signal: CombinedSignal,
        open_positions: list[dict],
        already_combined: list[CombinedSignal],
    ) -> bool:
        """Check portfolio-level risk constraints."""
        # Check max concurrent positions
        total_positions = len(open_positions) + len(already_combined)
        if total_positions >= settings.max_concurrent_positions:
            log.info("signal_skipped_max_positions", asset=signal.asset)
            return False

        # Check correlated exposure
        signal_group = _get_correlation_group(signal.asset)
        correlated_exposure = signal.size_usd

        for pos in open_positions:
            if _get_correlation_group(pos["asset"]) == signal_group:
                correlated_exposure += pos.get("size_usd", 0)

        for cs in already_combined:
            if _get_correlation_group(cs.asset) == signal_group:
                correlated_exposure += cs.size_usd

        max_correlated = settings.bankroll * MAX_CORRELATED_EXPOSURE_PCT
        if correlated_exposure > max_correlated:
            log.info(
                "signal_skipped_correlation",
                asset=signal.asset,
                group=signal_group,
                exposure=round(correlated_exposure, 2),
                max=round(max_correlated, 2),
            )
            return False

        return True

    async def should_close_position(self, position: dict) -> tuple[bool, str]:
        """Evaluate whether an open position should be closed.

        Uses the most recent raw signals from the last combine() call.
        Returns (should_close, reason).
        """
        asset = position.get("asset", "")
        side = position.get("side", "")
        unrealized_pnl = position.get("unrealized_pnl", 0)
        entry_price = position.get("entry_price", 0)

        # Check for significant unrealized loss beyond stop (shouldn't happen with TP/SL)
        if entry_price > 0:
            current = position.get("size_usd", 0)
            if current > 0 and unrealized_pnl / current < -0.08:
                return True, f"Unrealized loss exceeds 8%: {unrealized_pnl:.2f}"

        # Check if recent signals oppose the current position
        opposing = [
            s for s in self._recent_raw_signals
            if s.asset == asset
            and s.side.value != side
            and s.confidence > 0.6
        ]
        if opposing:
            return True, f"Opposing signal from {opposing[0].source.value} (conf: {opposing[0].confidence})"

        return False, ""
