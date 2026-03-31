from __future__ import annotations

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
import structlog

log = structlog.get_logger()


class BotScheduler:
    """APScheduler wrapper for all periodic bot tasks."""

    def __init__(
        self,
        executor,
        pnl_tracker,
        telegram_notifier,
        strategies: dict,
    ) -> None:
        """
        Args:
            executor: The trade executor instance (execution.executor).
            pnl_tracker: PnLTracker instance (analytics.pnl).
            telegram_notifier: TelegramNotifier instance (telegram.bot).
            strategies: Dict of strategy instances keyed by name, e.g.
                        {"whale_tracker": ..., "funding_sniper": ...,
                         "liquidation_rider": ...}
        """
        self._executor = executor
        self._pnl = pnl_tracker
        self._telegram = telegram_notifier
        self._strategies = strategies
        self._scheduler = AsyncIOScheduler()
        log.info("bot_scheduler_initialized")

    # ------------------------------------------------------------------
    # Job definitions
    # ------------------------------------------------------------------

    def setup(self) -> None:
        """Register all scheduled jobs."""

        # Every 5 minutes: record portfolio snapshot + update open trade PnL
        # (was 1 min, increased to reduce API rate-limit pressure from funding history calls)
        self._scheduler.add_job(
            self._update_portfolio,
            IntervalTrigger(minutes=5),
            id="update_portfolio",
            name="Portfolio snapshot & PnL update",
            max_instances=1,
            replace_existing=True,
        )

        # Every 5 minutes: check predicted funding rates
        self._scheduler.add_job(
            self._check_predicted_fundings,
            IntervalTrigger(minutes=5),
            id="check_predicted_fundings",
            name="Check predicted funding rates",
            max_instances=1,
            replace_existing=True,
        )

        # Every 5 minutes: check liquidatable positions
        self._scheduler.add_job(
            self._check_liquidatable,
            IntervalTrigger(minutes=5),
            id="check_liquidatable",
            name="Check liquidatable positions",
            max_instances=1,
            replace_existing=True,
        )

        # Every 30 minutes: update whale wallet scores
        self._scheduler.add_job(
            self._update_whale_scores,
            IntervalTrigger(minutes=30),
            id="update_whale_scores",
            name="Recalculate whale wallet scores",
            max_instances=1,
            replace_existing=True,
        )

        # Every 30 minutes: refresh dead man's switch (2400s timeout, well within refresh interval)
        self._scheduler.add_job(
            self._refresh_dead_mans_switch,
            IntervalTrigger(minutes=30),
            id="refresh_dead_mans_switch",
            name="Refresh dead man's switch",
            max_instances=1,
            replace_existing=True,
        )

        # Every 1 minute: reconcile exchange positions with DB + software SL/TP guard
        self._scheduler.add_job(
            self._reconcile_positions,
            IntervalTrigger(minutes=1),
            id="reconcile_positions",
            name="Reconcile exchange vs DB positions",
            max_instances=1,
            replace_existing=True,
        )

        # Daily at 23:59 ET: send daily report
        self._scheduler.add_job(
            self._send_daily_report,
            CronTrigger(hour=23, minute=59, timezone="America/New_York"),
            id="send_daily_report",
            name="Send daily Telegram report",
            max_instances=1,
            replace_existing=True,
        )

        log.info(
            "scheduler_jobs_configured",
            job_count=len(self._scheduler.get_jobs()),
        )

    # ------------------------------------------------------------------
    # Job implementations
    # ------------------------------------------------------------------

    async def _update_portfolio(self) -> None:
        """Record portfolio snapshot and update PnL for open trades."""
        try:
            await self._pnl.record_portfolio_snapshot(self._executor)
            await self._pnl.update_open_trades(self._executor)
        except Exception:
            log.exception("scheduled_update_portfolio_failed")

    async def _check_predicted_fundings(self) -> None:
        """Query predicted funding rates and feed to funding_sniper strategy."""
        try:
            funding_sniper = self._strategies.get("funding_sniper")
            if funding_sniper is None:
                return
            predicted = await self._executor.get_predicted_fundings()
            if predicted:
                await funding_sniper.update_predicted_fundings(predicted)
            log.debug(
                "predicted_fundings_checked",
                count=len(predicted) if predicted else 0,
            )
        except Exception:
            log.exception("scheduled_check_fundings_failed")

    async def _check_liquidatable(self) -> None:
        """Query liquidatable positions and feed to liquidation_rider strategy."""
        try:
            liq_rider = self._strategies.get("liquidation_rider")
            if liq_rider is None:
                return
            liquidatable = await self._executor.get_liquidatable()
            if liquidatable:
                await liq_rider.check_liquidatable(liquidatable)
            log.debug(
                "liquidatable_checked",
                count=len(liquidatable) if liquidatable else 0,
            )
        except Exception:
            log.exception("scheduled_check_liquidatable_failed")

    async def _update_whale_scores(self) -> None:
        """Recalculate whale wallet scores."""
        try:
            whale_tracker = self._strategies.get("whale_tracker")
            if whale_tracker is None:
                return
            await whale_tracker.update_wallet_scores()
            log.debug("whale_scores_updated")
        except Exception:
            log.exception("scheduled_whale_scores_failed")

    async def _reconcile_positions(self) -> None:
        """Compare exchange positions to DB and mark stale DB trades as closed.

        Three reconciliation passes:
        1. Close DB trades whose asset no longer exists on exchange (using
           actual fill price from Hyperliquid when available, else mid price)
        2. Deduplicate: if multiple DB trades exist for the same on-exchange asset,
           keep the oldest and close the rest as duplicates
        3. Software SL/TP guard: force-close real positions that have breached
           their stop loss or take profit but whose on-chain trigger order
           didn't fire (e.g. cancelled by dead man's switch, or failed to place)
        """
        try:
            from collections import defaultdict
            from hlbot.data import db as _db

            # Get actual exchange positions
            exchange_positions = await self._executor.get_open_positions()
            exchange_assets = {p["asset"] for p in exchange_positions}

            # Get DB open trades (real only — paper trades don't exist on exchange)
            db_open = await _db.get_open_trades()
            if not db_open:
                return

            # Get current prices for exit price estimation
            mids = await self._executor.get_all_mids()

            stale_count = 0
            dedup_count = 0
            guard_count = 0

            # Pass 1: Close trades whose asset is no longer on exchange
            remaining = []
            for row in db_open:
                if row["asset"] not in exchange_assets:
                    # Try to get actual fill price from Hyperliquid
                    fill_price = await self._executor.get_recent_close_fill(
                        row["asset"], lookback_ms=180_000  # 3 min lookback
                    )
                    exit_price = fill_price or mids.get(row["asset"], row.get("entry_price", 0))
                    price_source = "fill" if fill_price else "mid"
                    await _db.close_trade_by_reconciliation(
                        trade_id=row["id"],
                        exit_price=float(exit_price),
                    )
                    stale_count += 1
                    log.info(
                        "reconciliation_close_detail",
                        asset=row["asset"],
                        trade_id=row["id"],
                        exit_price=round(float(exit_price), 6),
                        price_source=price_source,
                    )

                    # Also update funding sniper active set
                    funding_sniper = self._strategies.get("funding_sniper")
                    if funding_sniper and row.get("signal_source") == "funding_sniper":
                        funding_sniper.mark_position_closed(row["asset"])
                else:
                    remaining.append(row)

            # Pass 2: Deduplicate — keep oldest trade per asset, close duplicates
            by_asset = defaultdict(list)
            for row in remaining:
                by_asset[row["asset"]].append(row)

            for asset, trades in by_asset.items():
                if len(trades) <= 1:
                    continue
                # Sort by opened_at ascending, keep the oldest
                trades.sort(key=lambda t: t.get("opened_at", 0))
                for dupe in trades[1:]:
                    exit_price = mids.get(asset, dupe.get("entry_price", 0))
                    await _db.close_trade_by_reconciliation(
                        trade_id=dupe["id"],
                        exit_price=float(exit_price),
                    )
                    dedup_count += 1

            # Pass 3: Software SL/TP guard — catch positions whose trigger
            # orders didn't fire (failed placement, dead man's switch, etc.)
            for row in remaining:
                asset = row["asset"]
                if asset not in by_asset or len(by_asset[asset]) > 1:
                    continue  # skip dupes already handled
                sl = row.get("stop_loss_price")
                tp = row.get("take_profit_price")
                if not sl and not tp:
                    continue
                current_price = mids.get(asset)
                if not current_price:
                    continue
                side = row.get("side", "buy")
                should_close = False
                reason = ""
                if side == "buy":
                    if sl and current_price <= sl:
                        should_close = True
                        reason = f"software_sl_guard: price {current_price:.6f} <= SL {sl:.6f}"
                    elif tp and current_price >= tp:
                        should_close = True
                        reason = f"software_tp_guard: price {current_price:.6f} >= TP {tp:.6f}"
                else:  # sell
                    if sl and current_price >= sl:
                        should_close = True
                        reason = f"software_sl_guard: price {current_price:.6f} >= SL {sl:.6f}"
                    elif tp and current_price <= tp:
                        should_close = True
                        reason = f"software_tp_guard: price {current_price:.6f} <= TP {tp:.6f}"

                if should_close:
                    log.warning("software_sltp_guard_triggered", asset=asset, reason=reason)
                    try:
                        result = await self._executor.close_position(asset)
                        if result:
                            guard_count += 1
                            log.info("software_guard_closed", asset=asset, reason=reason)
                    except Exception:
                        log.exception("software_guard_close_failed", asset=asset)

            if stale_count or dedup_count or guard_count:
                log.warning(
                    "reconciliation_closed_stale",
                    stale_count=stale_count,
                    dedup_count=dedup_count,
                    guard_count=guard_count,
                    exchange_positions=len(exchange_positions),
                    db_open_before=len(db_open),
                )
        except Exception:
            log.exception("reconciliation_failed")

    async def _refresh_dead_mans_switch(self) -> None:
        """Reset the dead man's switch with 2400 second timeout (40 min).

        Hyperliquid's scheduleCancel will cancel all open orders if
        not refreshed before the timeout.  Refreshed every 30 min,
        giving 10 min of buffer.
        """
        try:
            await self._executor.set_dead_mans_switch()  # default 2400s
            log.debug("dead_mans_switch_refreshed", timeout=2400)
        except Exception:
            log.exception("scheduled_dead_mans_switch_failed")
            # This is critical -- alert via Telegram
            try:
                await self._telegram.send_error_alert(
                    "Dead man's switch refresh FAILED. "
                    "Orders may be cancelled automatically."
                )
            except Exception:
                log.exception("telegram_dms_alert_failed")

    async def _send_daily_report(self) -> None:
        """Compile and send the daily Telegram report."""
        try:
            stats = await self._pnl.get_daily_stats()
            portfolio = await self._pnl.get_portfolio_summary(self._executor)
            await self._telegram.send_daily_report(stats, portfolio)
            log.info("daily_report_sent")
        except Exception:
            log.exception("scheduled_daily_report_failed")

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start the scheduler."""
        self._scheduler.start()
        log.info(
            "scheduler_started",
            jobs=[j.id for j in self._scheduler.get_jobs()],
        )

    async def stop(self) -> None:
        """Shutdown the scheduler gracefully."""
        self._scheduler.shutdown(wait=False)
        log.info("scheduler_stopped")
