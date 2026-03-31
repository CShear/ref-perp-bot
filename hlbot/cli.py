from __future__ import annotations

import asyncio
import signal
import time

import structlog
import typer

app = typer.Typer(help="Hyperliquid multi-strategy trading bot CLI.")


def _configure_logging(json_output: bool = False) -> None:
    from hlbot.config import settings

    shared_processors = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    if json_output:
        renderer = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer()

    import logging
    level = getattr(logging, settings.log_level.upper(), logging.INFO)

    structlog.configure(
        processors=[*shared_processors, renderer],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


async def _run_bot(json_logs: bool) -> None:
    _configure_logging(json_output=json_logs)
    log = structlog.get_logger()

    log.info("bot_starting", version="0.1.0")

    # 1. Initialize database
    from hlbot.data.db import init_db
    await init_db()

    # 2. Create and initialize executor
    from hlbot.execution.executor import Executor
    executor = Executor()
    await executor.initialize()

    # 3. Create strategies
    from hlbot.config import settings
    from hlbot.strategies.whale_tracker import WhaleTracker
    from hlbot.strategies.funding_sniper import FundingSniper
    from hlbot.strategies.liquidation_rider import LiquidationRider
    from hlbot.data.models import SignalSource

    whale_tracker = WhaleTracker() if settings.whale_tracker_enabled else None
    funding_sniper = FundingSniper() if settings.funding_sniper_enabled else None
    liquidation_rider = LiquidationRider() if settings.liquidation_rider_enabled else None

    if whale_tracker:
        await whale_tracker.initialize()
    if funding_sniper:
        await funding_sniper.initialize()
    if liquidation_rider:
        await liquidation_rider.initialize()

    strategies = {}
    if whale_tracker:
        strategies["whale_tracker"] = whale_tracker
    if funding_sniper:
        strategies["funding_sniper"] = funding_sniper
    if liquidation_rider:
        strategies["liquidation_rider"] = liquidation_rider

    log.info("strategies_loaded", names=list(strategies.keys()))

    # 4. Create signal combiner
    from hlbot.strategies.combiner import SignalCombiner
    combiner = SignalCombiner(whale_tracker, funding_sniper, liquidation_rider)

    # 5. Create PnL tracker and Telegram notifier
    from hlbot.analytics.pnl import PnLTracker
    from hlbot.telegram.bot import TelegramNotifier

    pnl_tracker = PnLTracker()
    telegram = TelegramNotifier()

    # 6. Create scheduler
    from hlbot.scheduler.scheduler import BotScheduler
    scheduler = BotScheduler(
        executor=executor,
        pnl_tracker=pnl_tracker,
        telegram_notifier=telegram,
        strategies=strategies,
    )
    scheduler.setup()

    # 7. Graceful shutdown handling
    shutdown_event = asyncio.Event()

    def _signal_handler(sig, frame):
        log.info("shutdown_signal_received", signal=sig)
        shutdown_event.set()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    # 8. Set up WebSocket manager with callbacks
    from hlbot.streams.ws_manager import WSManager
    ws = WSManager()

    # Subscribe to trade streams for top-volume assets only (WS limit ~15 subs)
    # allMids covers all prices; trades for whale tracking on most liquid coins
    ws_trade_coins = settings.tracked_asset_list[:5]  # BTC, ETH, SOL, HYPE, ARB
    ws.subscribe_trades(ws_trade_coins)
    ws.subscribe_all_mids()

    # Route trade data to strategies
    async def on_trade(data):
        if whale_tracker:
            await whale_tracker.on_trade(data)
        if liquidation_rider:
            await liquidation_rider.on_trade(data)

    async def on_asset_ctx(data):
        if funding_sniper and isinstance(data, dict):
            coin = data.get("coin", "")
            ctx = data.get("ctx", {})
            if coin and ctx:
                funding_sniper.on_funding_update(coin, ctx)

    async def on_all_mids(data):
        if isinstance(data, dict):
            mids = {k: float(v) for k, v in data.get("mids", data).items() if v}
            if whale_tracker:
                whale_tracker.update_prices(mids)
            if liquidation_rider:
                liquidation_rider.update_prices(mids)

    ws.on("trades", on_trade)
    ws.on("activeAssetCtx", on_asset_ctx)
    ws.on("allMids", on_all_mids)

    try:
        await scheduler.start()
        ws_task = asyncio.create_task(ws.start())

        await telegram.send_message(
            "[HL] Bot started\n"
            f"Strategies: {', '.join(strategies.keys())}\n"
            f"Tracked assets: {', '.join(settings.tracked_asset_list)}"
        )

        log.info("bot_running", strategies=list(strategies.keys()), assets=settings.tracked_asset_list)

        # 9. Main trading loop (every 30 seconds)
        while not shutdown_event.is_set():
            loop_start = time.time()

            try:
                # Get open positions to pass to combiner
                open_positions = await executor.get_open_positions()

                # Periodically evaluate funding opportunities
                if funding_sniper:
                    mids = await executor.get_all_mids()
                    predicted = await executor.get_predicted_fundings()
                    if predicted:
                        await funding_sniper.update_predicted_fundings(predicted)
                    await funding_sniper.evaluate_opportunities(mids)

                # Evaluate pre-cascade opportunities
                if liquidation_rider:
                    await liquidation_rider.evaluate_pre_cascade()

                # Collect and combine signals
                combined_signals = await combiner.combine(open_positions)

                from hlbot.data.db import insert_trade
                import uuid as _uuid

                for csig in combined_signals:
                    log.info(
                        "signal_actionable",
                        asset=csig.asset,
                        side=csig.side.value,
                        confidence=round(csig.confidence, 3),
                        size_usd=round(csig.size_usd, 2),
                        sources=[s.source.value for s in csig.sources],
                    )

                    try:
                        trade = await executor.open_position(
                            asset=csig.asset,
                            side=csig.side,
                            size_usd=csig.size_usd,
                        )
                        if trade and trade.status.value == "open":
                            trade.signal_source = csig.sources[0].source if csig.sources else trade.signal_source
                            trade.signal_confidence = csig.confidence
                            trade.signal_reason = csig.sources[0].reason if csig.sources else ""
                            await insert_trade(trade)
                            await telegram.notify_trade_opened(trade)
                            # Mark asset as active in funding sniper to prevent duplicate signals
                            if funding_sniper and trade.signal_source == SignalSource.FUNDING_SNIPER:
                                funding_sniper.mark_position_active(trade.asset)
                    except Exception:
                        log.exception("trade_execution_failed", asset=csig.asset)

                # Paper trade momentum signals (always, regardless of position count)
                if funding_sniper:
                    momentum_signals = await funding_sniper.get_momentum_signals()
                    if momentum_signals:
                        from hlbot.data.models import Side, Trade, TradeStatus, SignalSource
                        from hlbot.data.db import get_open_paper_trades
                        mids = await executor.get_all_mids()
                        open_paper = await get_open_paper_trades()
                        open_paper_assets = {p["asset"] for p in open_paper}
                        for msig in momentum_signals:
                            try:
                                if msig.asset in open_paper_assets:
                                    continue
                                mid_price = mids.get(msig.asset)
                                if not mid_price or float(mid_price) <= 0:
                                    continue
                                mid_price = float(mid_price)
                                direction = 1.0 if msig.side == Side.BUY else -1.0
                                sl_price = mid_price * (1 - direction * 0.03)
                                tp_price = mid_price * (1 + direction * 0.06)
                                size_units = msig.suggested_size_usd / mid_price
                                paper = Trade(
                                    id=f"paper-{_uuid.uuid4().hex[:12]}",
                                    asset=msig.asset,
                                    side=msig.side,
                                    entry_price=mid_price,
                                    size=size_units,
                                    size_usd=msig.suggested_size_usd,
                                    leverage=settings.default_leverage,
                                    status=TradeStatus.OPEN,
                                    signal_source=SignalSource.MOMENTUM_FUNDING,
                                    signal_confidence=msig.confidence,
                                    signal_reason=msig.reason,
                                    stop_loss_price=round(sl_price, 6),
                                    take_profit_price=round(tp_price, 6),
                                    paper_trade=True,
                                    opened_at=time.time(),
                                )
                                await insert_trade(paper)
                                log.info(
                                    "momentum_paper_trade_opened",
                                    asset=paper.asset,
                                    side=paper.side.value,
                                    entry=paper.entry_price,
                                    size_usd=paper.size_usd,
                                )
                            except Exception:
                                log.exception("momentum_paper_trade_failed", asset=msig.asset)

                # Paper trade skipped signals
                skipped = combiner.get_skipped_signals()
                if skipped:
                    from hlbot.data.models import Side, Trade, TradeStatus, SignalSource
                    from hlbot.data.db import get_open_paper_trades
                    mids = await executor.get_all_mids()
                    open_paper = await get_open_paper_trades()
                    open_paper_assets = {p["asset"] for p in open_paper}
                    for ssig in skipped:
                        try:
                            if ssig.asset in open_paper_assets:
                                continue
                            mid_price = mids.get(ssig.asset)
                            if not mid_price or mid_price <= 0:
                                continue
                            mid_price = float(mid_price)
                            # Simulate SL/TP like real trades (3% SL, 6% TP)
                            direction = 1.0 if ssig.side == Side.BUY else -1.0
                            sl_price = mid_price * (1 - direction * 0.03)
                            tp_price = mid_price * (1 + direction * 0.06)
                            size_units = ssig.size_usd / mid_price
                            paper = Trade(
                                id=f"paper-{_uuid.uuid4().hex[:12]}",
                                asset=ssig.asset,
                                side=ssig.side,
                                entry_price=mid_price,
                                size=size_units,
                                size_usd=ssig.size_usd,
                                leverage=settings.default_leverage,
                                status=TradeStatus.OPEN,
                                signal_source=ssig.sources[0].source if ssig.sources else SignalSource.WHALE_TRACKER,
                                signal_confidence=ssig.confidence,
                                signal_reason=ssig.sources[0].reason if ssig.sources else "",
                                stop_loss_price=round(sl_price, 6),
                                take_profit_price=round(tp_price, 6),
                                paper_trade=True,
                                opened_at=time.time(),
                            )
                            await insert_trade(paper)
                            log.info(
                                "paper_trade_opened",
                                asset=paper.asset,
                                side=paper.side.value,
                                entry=paper.entry_price,
                                size_usd=paper.size_usd,
                                confidence=paper.signal_confidence,
                            )
                        except Exception:
                            log.exception("paper_trade_create_failed", asset=ssig.asset)

                # Check if any open positions should be closed
                for pos in open_positions:
                    try:
                        should_close, reason = await combiner.should_close_position(pos)
                        if should_close:
                            result = await executor.close_position(pos["asset"])
                            if result:
                                log.info("position_closed_by_signal", asset=pos["asset"], reason=reason)
                    except Exception:
                        log.exception("close_check_failed", asset=pos.get("asset"))

            except Exception:
                log.exception("main_loop_error")

            elapsed = time.time() - loop_start
            sleep_time = max(0, 30.0 - elapsed)
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=sleep_time)
            except asyncio.TimeoutError:
                pass

    except asyncio.CancelledError:
        log.info("bot_cancelled")
    finally:
        log.info("bot_shutting_down")
        await telegram.send_message("[HL] Bot shutting down")
        await scheduler.stop()
        try:
            await ws.stop()
            ws_task.cancel()
            try:
                await ws_task
            except asyncio.CancelledError:
                pass
        except Exception:
            log.exception("ws_shutdown_error")
        await executor.shutdown()
        log.info("bot_stopped")


@app.command()
def run(
    json_logs: bool = typer.Option(False, "--json-logs", help="Output logs as JSON"),
) -> None:
    """Start the Hyperliquid trading bot."""
    try:
        asyncio.run(_run_bot(json_logs=json_logs))
    except KeyboardInterrupt:
        pass


@app.command()
def status() -> None:
    """Show current bot status and open positions."""
    _configure_logging()

    async def _status():
        from hlbot.data.db import get_open_trades, get_open_paper_trades
        open_trades = await get_open_trades()
        paper_trades = await get_open_paper_trades()

        typer.echo(f"\n{'=' * 60}")
        typer.echo("  Hyperliquid Bot Status")
        typer.echo(f"{'=' * 60}\n")
        typer.echo(f"  Open positions: {len(open_trades)}\n")

        if open_trades:
            for t in open_trades:
                pnl = t.get("total_pnl", 0.0)
                typer.echo(
                    f"  {t['asset']:<8} {t['side']:<6} "
                    f"${t['entry_price']:>10,.2f} "
                    f"${t['size_usd']:>8,.2f} "
                    f"{'+'if pnl >= 0 else ''}{pnl:.2f} "
                    f"{t.get('signal_source', 'n/a')}"
                )
        else:
            typer.echo("  No open positions.\n")

        if paper_trades:
            typer.echo(f"\n  Paper trades: {len(paper_trades)}\n")
            for t in paper_trades:
                pnl = t.get("total_pnl", 0.0)
                typer.echo(
                    f"  [PAPER] {t['asset']:<8} {t['side']:<6} "
                    f"${t['entry_price']:>10,.2f} "
                    f"${t['size_usd']:>8,.2f} "
                    f"{'+'if pnl >= 0 else ''}{pnl:.2f} "
                    f"{t.get('signal_source', 'n/a')}"
                )

    asyncio.run(_status())


@app.command()
def stats() -> None:
    """Show trading statistics."""
    _configure_logging()

    async def _stats():
        from hlbot.data.db import get_trade_stats, get_paper_trade_stats
        s = await get_trade_stats()

        if not s or not s.get("total_trades"):
            typer.echo("\n  No closed trades yet.\n")
        else:
            total = s.get("total_trades", 0)
            wins = s.get("wins", 0)
            losses = s.get("losses", 0)
            net_pnl = s.get("net_pnl", 0.0)

            typer.echo(f"\n{'=' * 60}")
            typer.echo("  Trading Statistics (Real)")
            typer.echo(f"{'=' * 60}")
            typer.echo(f"  Trades: {total} ({wins}W/{losses}L)")
            typer.echo(f"  Net P&L: {'+'if net_pnl >= 0 else ''}${net_pnl:,.2f}")
            typer.echo(f"  Trading: {'+'if s.get('net_trading_pnl',0) >= 0 else ''}${s.get('net_trading_pnl',0):,.2f}")
            typer.echo(f"  Funding: {'+'if s.get('net_funding_pnl',0) >= 0 else ''}${s.get('net_funding_pnl',0):,.2f}")
            typer.echo(f"  Fees: -${s.get('total_fees',0):,.2f}")

        ps = await get_paper_trade_stats()
        if ps and ps.get("total_trades"):
            ptotal = ps.get("total_trades", 0)
            pwins = ps.get("wins", 0)
            plosses = ps.get("losses", 0)
            pnet = ps.get("net_pnl", 0.0)

            typer.echo(f"\n{'=' * 60}")
            typer.echo("  Paper Trade Statistics")
            typer.echo(f"{'=' * 60}")
            typer.echo(f"  Trades: {ptotal} ({pwins}W/{plosses}L)")
            typer.echo(f"  Net P&L: {'+'if pnet >= 0 else ''}${pnet:,.2f}")
            typer.echo(f"  Trading: {'+'if ps.get('net_trading_pnl',0) >= 0 else ''}${ps.get('net_trading_pnl',0):,.2f}")
            typer.echo(f"  Best: {'+'if ps.get('best_trade',0) >= 0 else ''}${ps.get('best_trade',0):,.2f}")
            typer.echo(f"  Worst: {'+'if ps.get('worst_trade',0) >= 0 else ''}${ps.get('worst_trade',0):,.2f}")

        typer.echo()

    asyncio.run(_stats())


if __name__ == "__main__":
    app()
