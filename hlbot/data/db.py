from __future__ import annotations

import json
from pathlib import Path

import aiosqlite
import structlog

log = structlog.get_logger()

DB_PATH = Path(__file__).parent.parent.parent / "data" / "hlbot.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS trades (
    id TEXT PRIMARY KEY,
    asset TEXT NOT NULL,
    side TEXT NOT NULL,
    entry_price REAL NOT NULL,
    exit_price REAL,
    size REAL NOT NULL,
    size_usd REAL NOT NULL,
    leverage INTEGER DEFAULT 1,
    status TEXT DEFAULT 'pending',
    signal_source TEXT NOT NULL,
    signal_confidence REAL DEFAULT 0.0,
    signal_reason TEXT DEFAULT '',
    trading_pnl REAL DEFAULT 0.0,
    funding_pnl REAL DEFAULT 0.0,
    fees_paid REAL DEFAULT 0.0,
    rebates_earned REAL DEFAULT 0.0,
    total_pnl REAL DEFAULT 0.0,
    entry_order_id TEXT DEFAULT '',
    exit_order_id TEXT DEFAULT '',
    stop_loss_price REAL,
    take_profit_price REAL,
    slippage REAL DEFAULT 0.0,
    paper_trade INTEGER DEFAULT 0,
    opened_at REAL NOT NULL,
    closed_at REAL
);

CREATE TABLE IF NOT EXISTS signals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    asset TEXT NOT NULL,
    side TEXT NOT NULL,
    confidence REAL NOT NULL,
    suggested_size_usd REAL NOT NULL,
    reason TEXT NOT NULL,
    metadata TEXT DEFAULT '{}',
    acted_on INTEGER DEFAULT 0,
    timestamp REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS whale_wallets (
    address TEXT PRIMARY KEY,
    label TEXT DEFAULT '',
    win_rate REAL DEFAULT 0.0,
    total_pnl REAL DEFAULT 0.0,
    trade_count INTEGER DEFAULT 0,
    avg_return_pct REAL DEFAULT 0.0,
    score REAL DEFAULT 0.0,
    last_seen REAL DEFAULT 0.0,
    tracked_since REAL DEFAULT 0.0
);

CREATE TABLE IF NOT EXISTS whale_activity (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    wallet TEXT NOT NULL,
    asset TEXT NOT NULL,
    side TEXT NOT NULL,
    size_usd REAL NOT NULL,
    price REAL NOT NULL,
    tx_hash TEXT DEFAULT '',
    timestamp REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS funding_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asset TEXT NOT NULL,
    funding_rate REAL NOT NULL,
    predicted_rate REAL NOT NULL,
    open_interest REAL NOT NULL,
    mark_price REAL NOT NULL,
    oracle_price REAL NOT NULL,
    timestamp REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS liquidation_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asset TEXT NOT NULL,
    side TEXT NOT NULL,
    size_usd REAL NOT NULL,
    price REAL NOT NULL,
    wallet TEXT DEFAULT '',
    timestamp REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS portfolio_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    equity REAL NOT NULL,
    available_balance REAL NOT NULL,
    total_margin_used REAL NOT NULL,
    unrealized_pnl REAL NOT NULL,
    open_position_count INTEGER NOT NULL,
    timestamp REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_trades_status ON trades(status);
CREATE INDEX IF NOT EXISTS idx_trades_asset ON trades(asset);
CREATE INDEX IF NOT EXISTS idx_signals_source ON signals(source);
CREATE INDEX IF NOT EXISTS idx_signals_timestamp ON signals(timestamp);
CREATE INDEX IF NOT EXISTS idx_whale_activity_wallet ON whale_activity(wallet);
CREATE INDEX IF NOT EXISTS idx_whale_activity_timestamp ON whale_activity(timestamp);
CREATE INDEX IF NOT EXISTS idx_funding_snapshots_asset ON funding_snapshots(asset, timestamp);
CREATE INDEX IF NOT EXISTS idx_liquidation_events_asset ON liquidation_events(asset, timestamp);
"""


async def init_db() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript(SCHEMA)
        # Migration: add paper_trade column if missing (existing DBs)
        cursor = await db.execute("PRAGMA table_info(trades)")
        columns = {row[1] for row in await cursor.fetchall()}
        if "paper_trade" not in columns:
            await db.execute("ALTER TABLE trades ADD COLUMN paper_trade INTEGER DEFAULT 0")
        await db.commit()
    log.info("database_initialized", path=str(DB_PATH))


async def get_db() -> aiosqlite.Connection:
    db = await aiosqlite.connect(DB_PATH)
    db.row_factory = aiosqlite.Row
    return db


async def insert_trade(trade) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO trades (id, asset, side, entry_price, exit_price, size, size_usd,
               leverage, status, signal_source, signal_confidence, signal_reason,
               trading_pnl, funding_pnl, fees_paid, rebates_earned, total_pnl,
               entry_order_id, exit_order_id, stop_loss_price, take_profit_price,
               slippage, paper_trade, opened_at, closed_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                trade.id, trade.asset, trade.side.value, trade.entry_price,
                trade.exit_price, trade.size, trade.size_usd, trade.leverage,
                trade.status.value, trade.signal_source.value, trade.signal_confidence,
                trade.signal_reason, trade.trading_pnl, trade.funding_pnl,
                trade.fees_paid, trade.rebates_earned, trade.total_pnl,
                trade.entry_order_id, trade.exit_order_id, trade.stop_loss_price,
                trade.take_profit_price, trade.slippage,
                1 if trade.paper_trade else 0,
                trade.opened_at, trade.closed_at,
            ),
        )
        await db.commit()


async def update_trade(trade) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """UPDATE trades SET exit_price=?, status=?, trading_pnl=?, funding_pnl=?,
               fees_paid=?, rebates_earned=?, total_pnl=?, exit_order_id=?,
               slippage=?, closed_at=?
               WHERE id=?""",
            (
                trade.exit_price, trade.status.value, trade.trading_pnl,
                trade.funding_pnl, trade.fees_paid, trade.rebates_earned,
                trade.total_pnl, trade.exit_order_id, trade.slippage,
                trade.closed_at, trade.id,
            ),
        )
        await db.commit()


async def insert_signal(signal) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO signals (source, asset, side, confidence, suggested_size_usd,
               reason, metadata, timestamp)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                signal.source.value, signal.asset, signal.side.value,
                signal.confidence, signal.suggested_size_usd, signal.reason,
                json.dumps(signal.metadata), signal.timestamp,
            ),
        )
        await db.commit()


async def insert_whale_activity(activity) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO whale_activity (wallet, asset, side, size_usd, price, tx_hash, timestamp)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                activity.wallet, activity.asset, activity.side.value,
                activity.size_usd, activity.price, activity.tx_hash,
                activity.timestamp,
            ),
        )
        await db.commit()


async def insert_funding_snapshot(snap) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO funding_snapshots (asset, funding_rate, predicted_rate,
               open_interest, mark_price, oracle_price, timestamp)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                snap.asset, snap.funding_rate, snap.predicted_rate,
                snap.open_interest, snap.mark_price, snap.oracle_price,
                snap.timestamp,
            ),
        )
        await db.commit()


async def insert_liquidation_event(event) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO liquidation_events (asset, side, size_usd, price, wallet, timestamp)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (
                event.asset, event.side.value, event.size_usd,
                event.price, event.wallet, event.timestamp,
            ),
        )
        await db.commit()


async def close_trade_by_reconciliation(trade_id: str, exit_price: float) -> None:
    """Mark a trade as closed when reconciliation finds it's no longer on exchange."""
    import time as _time
    async with aiosqlite.connect(DB_PATH) as conn:
        conn.row_factory = aiosqlite.Row
        cursor = await conn.execute("SELECT * FROM trades WHERE id = ?", (trade_id,))
        row = await cursor.fetchone()
        if not row:
            return
        row = dict(row)
        entry_price = row.get("entry_price", 0)
        size = row.get("size", 0)
        side = row.get("side", "buy")
        direction = 1.0 if side == "buy" else -1.0
        trading_pnl = (exit_price - entry_price) * size * direction
        total_pnl = (
            trading_pnl
            + row.get("funding_pnl", 0)
            - row.get("fees_paid", 0)
            + row.get("rebates_earned", 0)
        )
        await conn.execute(
            """UPDATE trades SET exit_price=?, status='closed', trading_pnl=?,
               total_pnl=?, closed_at=?, exit_order_id='reconciliation'
               WHERE id=?""",
            (exit_price, trading_pnl, total_pnl, _time.time(), trade_id),
        )
        await conn.commit()
    log.info(
        "trade_closed_by_reconciliation",
        trade_id=trade_id,
        exit_price=round(exit_price, 4),
        pnl=round(total_pnl, 4),
    )


async def get_open_trades() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT * FROM trades WHERE status = 'open' AND paper_trade = 0 ORDER BY opened_at DESC"
        )
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]


async def get_open_paper_trades() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT * FROM trades WHERE status = 'open' AND paper_trade = 1 ORDER BY opened_at DESC"
        )
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]


async def get_tracked_whales() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT * FROM whale_wallets ORDER BY score DESC"
        )
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]


async def upsert_whale_wallet(wallet) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            """INSERT INTO whale_wallets (address, label, win_rate, total_pnl, trade_count,
               avg_return_pct, score, last_seen, tracked_since)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(address) DO UPDATE SET
               label=excluded.label, win_rate=excluded.win_rate, total_pnl=excluded.total_pnl,
               trade_count=excluded.trade_count, avg_return_pct=excluded.avg_return_pct,
               score=excluded.score, last_seen=excluded.last_seen""",
            (
                wallet.address, wallet.label, wallet.win_rate, wallet.total_pnl,
                wallet.trade_count, wallet.avg_return_pct, wallet.score,
                wallet.last_seen, wallet.last_seen,
            ),
        )
        await db.commit()


async def get_recent_signals(hours: int = 24) -> list[dict]:
    import time
    cutoff = time.time() - hours * 3600
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            "SELECT * FROM signals WHERE timestamp > ? ORDER BY timestamp DESC",
            (cutoff,),
        )
        rows = await cursor.fetchall()
        return [dict(r) for r in rows]


async def get_paper_trade_stats() -> dict:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            """SELECT
                COUNT(*) as total_trades,
                SUM(CASE WHEN total_pnl > 0 THEN 1 ELSE 0 END) as wins,
                SUM(CASE WHEN total_pnl <= 0 THEN 1 ELSE 0 END) as losses,
                SUM(total_pnl) as net_pnl,
                SUM(trading_pnl) as net_trading_pnl,
                SUM(funding_pnl) as net_funding_pnl,
                MIN(total_pnl) as worst_trade,
                MAX(total_pnl) as best_trade
               FROM trades WHERE status = 'closed' AND paper_trade = 1"""
        )
        row = await cursor.fetchone()
        return dict(row) if row else {}


async def get_trade_stats() -> dict:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            """SELECT
                COUNT(*) as total_trades,
                SUM(CASE WHEN total_pnl > 0 THEN 1 ELSE 0 END) as wins,
                SUM(CASE WHEN total_pnl <= 0 THEN 1 ELSE 0 END) as losses,
                SUM(total_pnl) as net_pnl,
                SUM(trading_pnl) as net_trading_pnl,
                SUM(funding_pnl) as net_funding_pnl,
                SUM(fees_paid) as total_fees,
                SUM(rebates_earned) as total_rebates,
                MIN(total_pnl) as worst_trade,
                MAX(total_pnl) as best_trade
               FROM trades WHERE status = 'closed' AND paper_trade = 0"""
        )
        row = await cursor.fetchone()
        return dict(row) if row else {}
