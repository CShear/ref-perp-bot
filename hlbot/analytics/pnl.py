from __future__ import annotations

import asyncio
import math
import time
from datetime import datetime, timezone

import aiosqlite
import structlog

from hlbot.data import db
from hlbot.data.models import PortfolioState, Side, SignalSource, Trade, TradeStatus

log = structlog.get_logger()


def _row_to_trade(row: dict) -> Trade:
    """Convert a DB row dict to a Trade dataclass."""
    return Trade(
        id=row["id"],
        asset=row["asset"],
        side=Side(row["side"]),
        entry_price=row["entry_price"],
        exit_price=row.get("exit_price"),
        size=row["size"],
        size_usd=row["size_usd"],
        leverage=row.get("leverage", 1),
        status=TradeStatus(row["status"]),
        signal_source=SignalSource(row["signal_source"]) if isinstance(row["signal_source"], str) else row["signal_source"],
        signal_confidence=row.get("signal_confidence", 0.0),
        signal_reason=row.get("signal_reason", ""),
        trading_pnl=row.get("trading_pnl", 0.0),
        funding_pnl=row.get("funding_pnl", 0.0),
        fees_paid=row.get("fees_paid", 0.0),
        rebates_earned=row.get("rebates_earned", 0.0),
        total_pnl=row.get("total_pnl", 0.0),
        entry_order_id=row.get("entry_order_id", ""),
        exit_order_id=row.get("exit_order_id", ""),
        stop_loss_price=row.get("stop_loss_price"),
        take_profit_price=row.get("take_profit_price"),
        slippage=row.get("slippage", 0.0),
        paper_trade=bool(row.get("paper_trade", 0)),
        opened_at=row.get("opened_at", 0.0),
        closed_at=row.get("closed_at"),
    )


class PnLTracker:
    """PnL decomposition and analytics engine."""

    def __init__(self) -> None:
        log.info("pnl_tracker_initialized")

    # ------------------------------------------------------------------
    # Open-trade updates
    # ------------------------------------------------------------------

    async def update_open_trades(self, executor) -> None:
        """Update PnL for every open trade (real and paper) using live market data.

        Uses batched API calls: one get_all_mids() for prices and one
        get_funding_history() per unique asset (not per trade) to stay
        well within the 1200 req/min rate limit.
        """
        open_rows = await db.get_open_trades()
        paper_rows = await db.get_open_paper_trades()
        all_rows = open_rows + paper_rows
        if not all_rows:
            return

        mids = await executor.get_all_mids()
        if not mids:
            return

        # Batch funding history: one call per unique asset, not per trade
        funding_cache: dict[str, list] = {}
        unique_assets = {row["asset"] for row in all_rows}
        for asset in unique_assets:
            max_hours = max(
                (time.time() - row["opened_at"]) / 3600
                for row in all_rows if row["asset"] == asset
            )
            if max_hours >= 1:
                try:
                    history = await executor.get_funding_history(
                        asset, hours=int(max_hours) + 1
                    )
                    funding_cache[asset] = history or []
                    # Throttle between calls to avoid rate limiting
                    await asyncio.sleep(0.05)
                except Exception:
                    funding_cache[asset] = []

        for row in all_rows:
            trade = _row_to_trade(row)
            try:
                # 1. Current price
                current_price = mids.get(trade.asset)
                if not current_price or current_price <= 0:
                    log.warning("pnl_skip_no_price", asset=trade.asset, trade_id=trade.id)
                    continue

                # 2. Trading PnL
                direction = 1.0 if trade.side == Side.BUY else -1.0
                trade.trading_pnl = (current_price - trade.entry_price) * trade.size * direction

                # 3. Estimate funding PnL from cached funding history
                hours_open = (time.time() - trade.opened_at) / 3600
                if hours_open >= 1:
                    history = funding_cache.get(trade.asset, [])
                    if history:
                        notional = trade.size * current_price
                        total_funding = sum(
                            float(h.get("fundingRate", 0)) for h in history
                            if float(h.get("time", 0)) / 1000 >= trade.opened_at
                        )
                        trade.funding_pnl = -direction * total_funding * notional

                # 4. Recompute total
                trade.compute_total_pnl()

                # 5. Auto-close paper trades if simulated SL/TP hit
                if trade.paper_trade:
                    closed = False
                    if trade.stop_loss_price is not None:
                        if (direction > 0 and current_price <= trade.stop_loss_price) or \
                           (direction < 0 and current_price >= trade.stop_loss_price):
                            trade.exit_price = trade.stop_loss_price
                            trade.status = TradeStatus.CLOSED
                            trade.closed_at = time.time()
                            trade.trading_pnl = (trade.exit_price - trade.entry_price) * trade.size * direction
                            trade.compute_total_pnl()
                            closed = True
                            log.info("paper_trade_stopped_out", trade_id=trade.id, asset=trade.asset,
                                     pnl=round(trade.total_pnl, 4))
                    if not closed and trade.take_profit_price is not None:
                        if (direction > 0 and current_price >= trade.take_profit_price) or \
                           (direction < 0 and current_price <= trade.take_profit_price):
                            trade.exit_price = trade.take_profit_price
                            trade.status = TradeStatus.CLOSED
                            trade.closed_at = time.time()
                            trade.trading_pnl = (trade.exit_price - trade.entry_price) * trade.size * direction
                            trade.compute_total_pnl()
                            log.info("paper_trade_tp_hit", trade_id=trade.id, asset=trade.asset,
                                     pnl=round(trade.total_pnl, 4))

                # 6. Persist
                await db.update_trade(trade)
                log.debug(
                    "pnl_updated",
                    trade_id=trade.id,
                    asset=trade.asset,
                    trading_pnl=round(trade.trading_pnl, 4),
                    funding_pnl=round(trade.funding_pnl, 4),
                    total_pnl=round(trade.total_pnl, 4),
                    current_price=current_price,
                    paper=trade.paper_trade,
                )

            except Exception:
                log.exception("pnl_update_failed", trade_id=trade.id, asset=trade.asset)

    # ------------------------------------------------------------------
    # Closing a trade
    # ------------------------------------------------------------------

    async def close_trade(
        self,
        trade_id: str,
        exit_price: float,
        fees: float = 0.0,
        rebates: float = 0.0,
    ) -> Trade | None:
        """Finalize a trade and mark it as closed.

        1. Calculate final trading PnL
        2. Sum up all funding payments during position
        3. Record fees and rebates
        4. Compute total PnL
        5. Update trade status to 'closed' in DB
        """
        # Fetch the trade from DB
        async with aiosqlite.connect(db.DB_PATH) as conn:
            conn.row_factory = aiosqlite.Row
            cursor = await conn.execute("SELECT * FROM trades WHERE id = ?", (trade_id,))
            row = await cursor.fetchone()
            if not row:
                log.error("close_trade_not_found", trade_id=trade_id)
                return None
            trade = _row_to_trade(dict(row))

        # 1. Final trading PnL
        direction = 1.0 if trade.side == Side.BUY else -1.0
        trade.trading_pnl = (exit_price - trade.entry_price) * trade.size * direction

        # 2. Funding -- keep whatever was last calculated (updated by update_open_trades)
        # Already stored in trade.funding_pnl

        # 3. Fees / rebates
        trade.fees_paid += fees
        trade.rebates_earned += rebates

        # 4. Compute total PnL
        trade.compute_total_pnl()

        # 5. Update status
        trade.exit_price = exit_price
        trade.status = TradeStatus.CLOSED
        trade.closed_at = time.time()

        await db.update_trade(trade)

        log.info(
            "trade_closed",
            trade_id=trade.id,
            asset=trade.asset,
            side=trade.side.value,
            entry=trade.entry_price,
            exit=exit_price,
            trading_pnl=round(trade.trading_pnl, 4),
            funding_pnl=round(trade.funding_pnl, 4),
            fees=round(trade.fees_paid, 4),
            rebates=round(trade.rebates_earned, 4),
            total_pnl=round(trade.total_pnl, 4),
        )
        return trade

    # ------------------------------------------------------------------
    # Daily stats
    # ------------------------------------------------------------------

    async def get_daily_stats(self) -> dict:
        """Compute stats for today (since midnight ET).

        Returns a dict with:
          - trades_opened / trades_closed
          - wins / losses / win_rate
          - net_pnl, net_trading_pnl, net_funding_pnl, total_fees
          - best_trade / worst_trade
          - strategy_breakdown: {source: {pnl, count}}
          - signals_generated / signals_acted
        """
        from zoneinfo import ZoneInfo

        now_et = datetime.now(ZoneInfo("America/New_York"))
        midnight_et = now_et.replace(hour=0, minute=0, second=0, microsecond=0)
        cutoff = midnight_et.timestamp()

        async with aiosqlite.connect(db.DB_PATH) as conn:
            conn.row_factory = aiosqlite.Row

            # Trades opened today (real only)
            cursor = await conn.execute(
                "SELECT COUNT(*) FROM trades WHERE opened_at >= ? AND paper_trade = 0", (cutoff,)
            )
            trades_opened = (await cursor.fetchone())[0]

            # Trades closed today (real only)
            cursor = await conn.execute(
                "SELECT * FROM trades WHERE closed_at >= ? AND status = 'closed' AND paper_trade = 0",
                (cutoff,),
            )
            closed_rows = [dict(r) for r in await cursor.fetchall()]

            trades_closed = len(closed_rows)
            wins = sum(1 for r in closed_rows if r.get("total_pnl", 0) > 0)
            losses = trades_closed - wins
            win_rate = (wins / trades_closed * 100) if trades_closed else 0.0

            net_pnl = sum(r.get("total_pnl", 0) for r in closed_rows)
            net_trading_pnl = sum(r.get("trading_pnl", 0) for r in closed_rows)
            net_funding_pnl = sum(r.get("funding_pnl", 0) for r in closed_rows)
            total_fees = sum(r.get("fees_paid", 0) for r in closed_rows)
            total_rebates = sum(r.get("rebates_earned", 0) for r in closed_rows)

            best_trade = max(
                (r.get("total_pnl", 0) for r in closed_rows), default=0.0
            )
            worst_trade = min(
                (r.get("total_pnl", 0) for r in closed_rows), default=0.0
            )

            # Strategy breakdown
            strategy_breakdown: dict[str, dict] = {}
            for r in closed_rows:
                src = r.get("signal_source", "unknown")
                if src not in strategy_breakdown:
                    strategy_breakdown[src] = {"pnl": 0.0, "count": 0}
                strategy_breakdown[src]["pnl"] += r.get("total_pnl", 0)
                strategy_breakdown[src]["count"] += 1

            # Signals today
            cursor = await conn.execute(
                "SELECT COUNT(*) FROM signals WHERE timestamp >= ?", (cutoff,)
            )
            signals_generated = (await cursor.fetchone())[0]

            cursor = await conn.execute(
                "SELECT COUNT(*) FROM signals WHERE timestamp >= ? AND acted_on = 1",
                (cutoff,),
            )
            signals_acted = (await cursor.fetchone())[0]

            # Paper trades today
            cursor = await conn.execute(
                "SELECT COUNT(*) FROM trades WHERE opened_at >= ? AND paper_trade = 1", (cutoff,)
            )
            paper_opened = (await cursor.fetchone())[0]

            cursor = await conn.execute(
                "SELECT * FROM trades WHERE closed_at >= ? AND status = 'closed' AND paper_trade = 1",
                (cutoff,),
            )
            paper_closed_rows = [dict(r) for r in await cursor.fetchall()]
            paper_closed = len(paper_closed_rows)
            paper_net_pnl = sum(r.get("total_pnl", 0) for r in paper_closed_rows)
            paper_wins = sum(1 for r in paper_closed_rows if r.get("total_pnl", 0) > 0)

            # Open paper trade count
            cursor = await conn.execute(
                "SELECT COUNT(*) FROM trades WHERE status = 'open' AND paper_trade = 1"
            )
            paper_open_count = (await cursor.fetchone())[0]

        return {
            "trades_opened": trades_opened,
            "trades_closed": trades_closed,
            "wins": wins,
            "losses": losses,
            "win_rate": win_rate,
            "net_pnl": net_pnl,
            "net_trading_pnl": net_trading_pnl,
            "net_funding_pnl": net_funding_pnl,
            "total_fees": total_fees,
            "total_rebates": total_rebates,
            "best_trade": best_trade,
            "worst_trade": worst_trade,
            "strategy_breakdown": strategy_breakdown,
            "signals_generated": signals_generated,
            "signals_acted": signals_acted,
            "paper_opened": paper_opened,
            "paper_closed": paper_closed,
            "paper_open_count": paper_open_count,
            "paper_net_pnl": paper_net_pnl,
            "paper_wins": paper_wins,
        }

    # ------------------------------------------------------------------
    # Portfolio summary
    # ------------------------------------------------------------------

    async def get_portfolio_summary(self, executor) -> dict:
        """Get current portfolio state from the executor.

        Returns a dict with:
          - equity, available_balance, total_margin_used
          - unrealized_pnl, open_position_count
          - max_drawdown from starting bankroll
        """
        from hlbot.config import settings as _settings

        try:
            state: PortfolioState = await executor.get_portfolio_state()
        except Exception:
            log.exception("portfolio_summary_failed")
            return {
                "equity": 0.0,
                "available_balance": 0.0,
                "total_margin_used": 0.0,
                "unrealized_pnl": 0.0,
                "open_position_count": 0,
                "max_drawdown": 0.0,
            }

        # Max drawdown: compare current equity to bankroll
        bankroll = _settings.bankroll
        drawdown = bankroll - state.equity if state.equity < bankroll else 0.0

        # Also check historical snapshots for max drawdown
        async with aiosqlite.connect(db.DB_PATH) as conn:
            conn.row_factory = aiosqlite.Row
            cursor = await conn.execute(
                "SELECT MIN(equity) as min_equity FROM portfolio_snapshots"
            )
            row = await cursor.fetchone()
            if row and row["min_equity"] is not None:
                historical_drawdown = bankroll - row["min_equity"]
                drawdown = max(drawdown, historical_drawdown)

        return {
            "equity": state.equity,
            "available_balance": state.available_balance,
            "total_margin_used": state.total_margin_used,
            "unrealized_pnl": state.unrealized_pnl,
            "open_position_count": state.open_position_count,
            "max_drawdown": drawdown,
        }

    # ------------------------------------------------------------------
    # Risk metrics
    # ------------------------------------------------------------------

    async def compute_sharpe(self, days: int = 7) -> float:
        """Compute annualized Sharpe ratio over the given lookback window.

        Uses daily PnL from portfolio snapshots.
        """
        cutoff = time.time() - days * 86400

        async with aiosqlite.connect(db.DB_PATH) as conn:
            conn.row_factory = aiosqlite.Row
            cursor = await conn.execute(
                """SELECT equity, timestamp FROM portfolio_snapshots
                   WHERE timestamp >= ?
                   ORDER BY timestamp ASC""",
                (cutoff,),
            )
            rows = [dict(r) for r in await cursor.fetchall()]

        if len(rows) < 2:
            return 0.0

        # Compute daily returns from first and last snapshot of each day
        daily_equity: dict[str, list[float]] = {}
        for r in rows:
            day_key = datetime.fromtimestamp(
                r["timestamp"], tz=timezone.utc
            ).strftime("%Y-%m-%d")
            if day_key not in daily_equity:
                daily_equity[day_key] = []
            daily_equity[day_key].append(r["equity"])

        # Get closing equity per day
        closing_equities = []
        for day in sorted(daily_equity.keys()):
            closing_equities.append(daily_equity[day][-1])

        if len(closing_equities) < 2:
            return 0.0

        # Daily returns
        returns = []
        for i in range(1, len(closing_equities)):
            prev = closing_equities[i - 1]
            if prev > 0:
                returns.append((closing_equities[i] - prev) / prev)

        if not returns:
            return 0.0

        mean_ret = sum(returns) / len(returns)
        variance = sum((r - mean_ret) ** 2 for r in returns) / len(returns)
        std_ret = math.sqrt(variance) if variance > 0 else 0.0

        if std_ret == 0:
            return 0.0

        # Annualize (365 trading days for crypto)
        sharpe = (mean_ret / std_ret) * math.sqrt(365)
        return round(sharpe, 4)

    # ------------------------------------------------------------------
    # Portfolio snapshots
    # ------------------------------------------------------------------

    async def record_portfolio_snapshot(self, executor) -> None:
        """Save current portfolio state to DB for historical tracking."""
        try:
            state: PortfolioState = await executor.get_portfolio_state()
        except Exception:
            log.exception("portfolio_snapshot_failed")
            return

        async with aiosqlite.connect(db.DB_PATH) as conn:
            await conn.execute(
                """INSERT INTO portfolio_snapshots
                   (equity, available_balance, total_margin_used, unrealized_pnl,
                    open_position_count, timestamp)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    state.equity,
                    state.available_balance,
                    state.total_margin_used,
                    state.unrealized_pnl,
                    state.open_position_count,
                    time.time(),
                ),
            )
            await conn.commit()

        log.debug(
            "portfolio_snapshot_recorded",
            equity=round(state.equity, 2),
            unrealized_pnl=round(state.unrealized_pnl, 2),
            positions=state.open_position_count,
        )
