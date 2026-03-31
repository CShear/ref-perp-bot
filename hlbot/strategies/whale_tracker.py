from __future__ import annotations

import time
from collections import defaultdict

import structlog

from hlbot.config import settings
from hlbot.data import db
from hlbot.data.models import (
    Signal,
    SignalSource,
    Side,
    WhaleActivity,
    WhaleWallet,
)

log = structlog.get_logger()

# Minimum trade size in USD to consider as "whale" activity
WHALE_TRADE_MIN_USD = 50_000
# Score threshold to generate signals
SIGNAL_SCORE_THRESHOLD = 0.6
# Time window for convergence detection (seconds)
CONVERGENCE_WINDOW = 300
# Convergence confidence boost
CONVERGENCE_BOOST = 0.15


class WhaleTracker:
    """Tracks top-performing wallets and generates copy-trade signals."""

    def __init__(self) -> None:
        self._tracked_wallets: dict[str, WhaleWallet] = {}
        self._pending_signals: list[Signal] = []
        self._recent_activity: list[WhaleActivity] = []
        # Per-asset recent whale trades for convergence detection
        self._asset_whale_trades: dict[str, list[dict]] = defaultdict(list)
        # Track trade volume per wallet for discovery
        self._volume_tracker: dict[str, float] = defaultdict(float)
        self._trade_count_tracker: dict[str, int] = defaultdict(int)
        self._mid_prices: dict[str, float] = {}

    async def initialize(self) -> None:
        rows = await db.get_tracked_whales()
        for row in rows:
            w = WhaleWallet(
                address=row["address"],
                label=row.get("label", ""),
                win_rate=row.get("win_rate", 0),
                total_pnl=row.get("total_pnl", 0),
                trade_count=row.get("trade_count", 0),
                avg_return_pct=row.get("avg_return_pct", 0),
                score=row.get("score", 0),
                last_seen=row.get("last_seen", 0),
            )
            self._tracked_wallets[w.address.lower()] = w
        log.info("whale_tracker_initialized", tracked_wallets=len(self._tracked_wallets))

    def update_prices(self, mids: dict[str, float]) -> None:
        self._mid_prices = mids

    async def on_trade(self, trade_data: dict) -> None:
        """Process a trade from the WebSocket stream.

        trade_data is either a single trade dict or a list of trades.
        Each trade: {coin, side, px, sz, time, users: [buyer, seller]}
        """
        trades = trade_data if isinstance(trade_data, list) else [trade_data]

        for trade in trades:
            coin = trade.get("coin", "")
            price = float(trade.get("px", 0))
            size = float(trade.get("sz", 0))
            size_usd = price * size
            users = trade.get("users", [])
            trade_side = trade.get("side", "").upper()
            ts = trade.get("time", time.time() * 1000) / 1000

            if len(users) < 2:
                continue

            buyer = users[0].lower()
            seller = users[1].lower()

            # Track volume for whale discovery
            self._volume_tracker[buyer] += size_usd
            self._volume_tracker[seller] += size_usd
            self._trade_count_tracker[buyer] += 1
            self._trade_count_tracker[seller] += 1

            # Check if either party is a tracked whale
            for addr, side in [(buyer, Side.BUY), (seller, Side.SELL)]:
                if addr not in self._tracked_wallets:
                    continue
                if size_usd < WHALE_TRADE_MIN_USD:
                    continue

                whale = self._tracked_wallets[addr]
                whale.last_seen = ts

                activity = WhaleActivity(
                    wallet=addr,
                    asset=coin,
                    side=side,
                    size_usd=size_usd,
                    price=price,
                    timestamp=ts,
                    tx_hash=trade.get("hash", ""),
                )
                self._recent_activity.append(activity)
                await db.insert_whale_activity(activity)

                # Record for convergence detection
                self._asset_whale_trades[coin].append({
                    "wallet": addr,
                    "side": side,
                    "size_usd": size_usd,
                    "timestamp": ts,
                    "score": whale.score,
                })
                # Prune old entries
                cutoff = time.time() - CONVERGENCE_WINDOW
                self._asset_whale_trades[coin] = [
                    t for t in self._asset_whale_trades[coin] if t["timestamp"] > cutoff
                ]

                # Generate signal if whale has high enough score
                if whale.score >= SIGNAL_SCORE_THRESHOLD:
                    await self._generate_signal(whale, activity, coin)

                log.info(
                    "whale_trade_detected",
                    wallet=addr[:10] + "...",
                    label=whale.label,
                    asset=coin,
                    side=side.value,
                    size_usd=round(size_usd),
                    score=round(whale.score, 2),
                )

    async def _generate_signal(self, whale: WhaleWallet, activity: WhaleActivity, coin: str) -> None:
        size_factor = min(activity.size_usd / 100_000, 1.5)
        confidence = min(whale.score * (0.5 + 0.3 * size_factor), 0.9)

        # Check for convergence (multiple whales same direction)
        convergence = self._check_convergence(coin, activity.side)
        if convergence > 1:
            confidence = min(confidence + CONVERGENCE_BOOST, 0.95)

        suggested_size = max(
            settings.min_order_notional,
            min(settings.bankroll * settings.max_position_pct, settings.min_order_notional * 3),
        )

        signal = Signal(
            source=SignalSource.WHALE_TRACKER,
            asset=coin,
            side=activity.side,
            confidence=confidence,
            suggested_size_usd=suggested_size,
            reason=f"Whale {whale.address[:10]}... ({whale.label or 'unlabeled'}) "
                   f"{'bought' if activity.side == Side.BUY else 'sold'} "
                   f"${activity.size_usd:,.0f} {coin}"
                   f"{f' (convergence: {convergence} whales)' if convergence > 1 else ''}",
            metadata={
                "whale_address": whale.address,
                "whale_score": whale.score,
                "trade_size_usd": activity.size_usd,
                "convergence_count": convergence,
            },
        )
        self._pending_signals.append(signal)
        await db.insert_signal(signal)

    def _check_convergence(self, coin: str, side: Side) -> int:
        """Count how many distinct whales traded the same direction recently."""
        recent = self._asset_whale_trades.get(coin, [])
        wallets_same_side = set()
        for t in recent:
            if t["side"] == side:
                wallets_same_side.add(t["wallet"])
        return len(wallets_same_side)

    async def discover_whales(self) -> None:
        """Analyze accumulated trade data to find new whale wallets."""
        for addr, volume in self._volume_tracker.items():
            if addr in self._tracked_wallets:
                continue
            trade_count = self._trade_count_tracker.get(addr, 0)
            # Heuristic: high volume + reasonable trade count = whale
            if volume > 500_000 and trade_count > 5:
                score = min(volume / 5_000_000, 0.7)  # Start conservative
                whale = WhaleWallet(
                    address=addr,
                    score=score,
                    trade_count=trade_count,
                    last_seen=time.time(),
                )
                self._tracked_wallets[addr] = whale
                await db.upsert_whale_wallet(whale)
                log.info(
                    "whale_discovered",
                    address=addr[:10] + "...",
                    volume=round(volume),
                    trades=trade_count,
                    score=round(score, 2),
                )

    async def update_wallet_scores(self) -> None:
        """Recalculate scores for all tracked wallets based on recent performance."""
        for addr, whale in self._tracked_wallets.items():
            # Decay score slowly toward neutral
            whale.score = whale.score * 0.98
            # Boost score based on recent activity volume
            recent = [a for a in self._recent_activity if a.wallet == addr and a.timestamp > time.time() - 86400]
            if recent:
                activity_boost = min(len(recent) * 0.02, 0.1)
                whale.score = min(whale.score + activity_boost, 1.0)
            await db.upsert_whale_wallet(whale)

    async def get_signals(self) -> list[Signal]:
        signals = self._pending_signals.copy()
        self._pending_signals.clear()
        return signals

    def add_wallet(self, address: str, label: str = "", score: float = 0.7) -> None:
        """Manually add a wallet to track."""
        addr = address.lower()
        self._tracked_wallets[addr] = WhaleWallet(
            address=addr, label=label, score=score, last_seen=time.time()
        )
        log.info("whale_added", address=addr[:10] + "...", label=label, score=score)
