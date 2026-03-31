from __future__ import annotations

import time
from datetime import datetime, timezone

import structlog
from telegram import Bot
from telegram.constants import ParseMode

from hlbot.config import settings

log = structlog.get_logger()


class TelegramNotifier:
    """Sends trade alerts and daily reports via Telegram."""

    def __init__(self) -> None:
        self._bot: Bot | None = None
        self._chat_id: str = settings.telegram_chat_id

        if settings.telegram_bot_token:
            self._bot = Bot(token=settings.telegram_bot_token)
            log.info("telegram_notifier_initialized", chat_id=self._chat_id)
        else:
            log.warning(
                "telegram_not_configured",
                reason="bot token is empty, notifications disabled",
            )

    @property
    def enabled(self) -> bool:
        return self._bot is not None

    async def send_message(self, text: str) -> None:
        """Send a message with HTML formatting."""
        if not self.enabled:
            log.debug("telegram_skip", reason="not configured")
            return
        try:
            await self._bot.send_message(
                chat_id=self._chat_id,
                text=text,
                parse_mode=ParseMode.HTML,
            )
            log.debug("telegram_message_sent", length=len(text))
        except Exception:
            log.exception("telegram_send_failed")

    # ------------------------------------------------------------------
    # Trade notifications
    # ------------------------------------------------------------------

    async def notify_trade_opened(self, trade) -> None:
        """Format and send a trade-opened notification."""
        direction = "LONG" if trade.side.value == "buy" else "SHORT"
        sl_text = f"${trade.stop_loss_price:,.2f}" if trade.stop_loss_price else "none"
        tp_text = f"${trade.take_profit_price:,.2f}" if trade.take_profit_price else "none"

        reason_text = trade.signal_reason or "n/a"

        text = (
            f"\U0001f535 <b>[HL] OPENED: {direction} {trade.asset} @ ${trade.entry_price:,.2f}</b>\n"
            f"Size: ${trade.size_usd:,.2f} ({trade.leverage}x leverage)\n"
            f"Signal: {trade.signal_source.value} (confidence: {trade.signal_confidence:.2f})\n"
            f"Reason: {reason_text}\n"
            f"Stop Loss: {sl_text} | Take Profit: {tp_text}"
        )
        await self.send_message(text)

    async def notify_trade_closed(self, trade) -> None:
        """Format and send a trade-closed notification."""
        direction = "LONG" if trade.side.value == "buy" else "SHORT"
        emoji = "\U0001f7e2" if trade.total_pnl >= 0 else "\U0001f534"

        pnl_pct = (trade.total_pnl / trade.size_usd * 100) if trade.size_usd else 0.0
        pnl_sign = "+" if trade.total_pnl >= 0 else ""

        exit_price = trade.exit_price if trade.exit_price is not None else 0.0

        # Duration
        duration_str = "n/a"
        if trade.closed_at and trade.opened_at:
            duration_secs = trade.closed_at - trade.opened_at
            hours = int(duration_secs // 3600)
            minutes = int((duration_secs % 3600) // 60)
            duration_str = f"{hours}h {minutes}m"

        fee_sign = "-" if trade.fees_paid > 0 else ""
        funding_sign = "+" if trade.funding_pnl >= 0 else ""
        trading_sign = "+" if trade.trading_pnl >= 0 else ""

        text = (
            f"{emoji} <b>[HL] CLOSED: {direction} {trade.asset} -- P&L: "
            f"{pnl_sign}${trade.total_pnl:,.2f} ({pnl_sign}{pnl_pct:.1f}%)</b>\n"
            f"Entry: ${trade.entry_price:,.2f} -> Exit: ${exit_price:,.2f}\n"
            f"Trading PnL: {trading_sign}${trade.trading_pnl:,.2f} | "
            f"Funding: {funding_sign}${trade.funding_pnl:,.2f} | "
            f"Fees: {fee_sign}${trade.fees_paid:,.2f}\n"
            f"Duration: {duration_str}"
        )
        await self.send_message(text)

    # ------------------------------------------------------------------
    # Daily report
    # ------------------------------------------------------------------

    async def send_daily_report(self, stats: dict, portfolio: dict) -> None:
        """Send a comprehensive daily summary."""
        now = datetime.now(timezone.utc)
        date_str = now.strftime("%b %d, %Y")

        equity = portfolio.get("equity", 0.0)
        bankroll = settings.bankroll
        equity_diff = equity - bankroll
        equity_sign = "+" if equity_diff >= 0 else ""
        open_count = portfolio.get("open_position_count", 0)

        trades_opened = stats.get("trades_opened", 0)
        trades_closed = stats.get("trades_closed", 0)
        wins = stats.get("wins", 0)
        losses = stats.get("losses", 0)
        win_rate = (wins / trades_closed * 100) if trades_closed else 0.0
        net_pnl = stats.get("net_pnl", 0.0)
        net_pnl_sign = "+" if net_pnl >= 0 else ""

        trading_pnl = stats.get("net_trading_pnl", 0.0)
        funding_pnl = stats.get("net_funding_pnl", 0.0)
        total_fees = stats.get("total_fees", 0.0)
        trading_sign = "+" if trading_pnl >= 0 else ""
        funding_sign = "+" if funding_pnl >= 0 else ""
        fees_sign = "-" if total_fees > 0 else ""

        # Strategy breakdown
        strategy_lines = []
        strategy_breakdown = stats.get("strategy_breakdown", {})
        for strat_name, strat_data in strategy_breakdown.items():
            s_pnl = strat_data.get("pnl", 0.0)
            s_count = strat_data.get("count", 0)
            s_sign = "+" if s_pnl >= 0 else ""
            display_name = strat_name.replace("_", " ").title()
            strategy_lines.append(
                f"  \u2022 {display_name}: {s_sign}${s_pnl:,.2f} ({s_count} trades)"
            )

        strategy_section = (
            "\n".join(strategy_lines) if strategy_lines else "  \u2022 No closed trades today"
        )

        signals_generated = stats.get("signals_generated", 0)
        signals_acted = stats.get("signals_acted", 0)

        # Paper trade summary
        paper_opened = stats.get("paper_opened", 0)
        paper_closed = stats.get("paper_closed", 0)
        paper_open_count = stats.get("paper_open_count", 0)
        paper_net_pnl = stats.get("paper_net_pnl", 0.0)
        paper_wins = stats.get("paper_wins", 0)

        paper_section = ""
        if paper_opened or paper_closed or paper_open_count:
            p_sign = "+" if paper_net_pnl >= 0 else ""
            paper_section = (
                f"\n"
                f"<b>Paper Trades:</b>\n"
                f"  \u2022 Opened: {paper_opened}, Closed: {paper_closed}\n"
                f"  \u2022 Still open: {paper_open_count}\n"
                f"  \u2022 Closed P&L: {p_sign}${paper_net_pnl:,.2f} ({paper_wins}W/{paper_closed - paper_wins}L)\n"
            )

        text = (
            f"\U0001f4ca <b>[HL] DAILY REPORT -- {date_str}</b>\n"
            f"\n"
            f"Portfolio: ${equity:,.2f} (bankroll: ${bankroll:,.2f}, {equity_sign}${equity_diff:,.2f})\n"
            f"Open positions: {open_count}\n"
            f"\n"
            f"<b>Today's Activity:</b>\n"
            f"  \u2022 Trades: {trades_opened} opened, {trades_closed} closed\n"
            f"  \u2022 Win rate: {win_rate:.0f}% ({wins}W/{losses}L)\n"
            f"  \u2022 Net P&L: {net_pnl_sign}${net_pnl:,.2f}\n"
            f"\n"
            f"<b>P&L Breakdown:</b>\n"
            f"  \u2022 Trading: {trading_sign}${trading_pnl:,.2f}\n"
            f"  \u2022 Funding: {funding_sign}${funding_pnl:,.2f}\n"
            f"  \u2022 Fees: {fees_sign}${total_fees:,.2f}\n"
            f"\n"
            f"<b>Strategy Performance:</b>\n"
            f"{strategy_section}\n"
            f"{paper_section}"
            f"\n"
            f"Top signals: {signals_generated} generated, {signals_acted} acted on"
        )
        await self.send_message(text)

    # ------------------------------------------------------------------
    # Error alerts
    # ------------------------------------------------------------------

    async def send_error_alert(self, error: str) -> None:
        """Send an error notification for critical failures."""
        now = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
        text = f"\u26a0\ufe0f <b>ERROR</b> ({now})\n<pre>{error}</pre>"
        await self.send_message(text)
