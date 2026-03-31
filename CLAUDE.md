# Hyperliquid Multi-Strategy Trading Bot

## What This Is
Automated trading bot for Hyperliquid DEX running 3 parallel strategies. Goal: collect data, validate strategies, then scale up capital.

## Current Status
- **Mode**: Reference implementation
- **Main wallet**: `0x_YOUR_WALLET_ADDRESS`
- **API wallet**: `0x_YOUR_API_WALLET_ADDRESS`
- **Bankroll**: $1000
- **Min order**: $10 notional (Hyperliquid enforced minimum)
- **Max position**: 5% of bankroll per trade (~$50)
- **Max concurrent positions**: 10
- **Default leverage**: 3x
- **Tracked assets**: BTC, ETH, SOL, HYPE, ARB, DOGE, WIF, PEPE, SUI, AVAX

## Strategies
1. **Whale Tracker** — Monitors trade stream for wallet addresses, tracks high-volume traders ($500K+), generates copy-trade signals when multiple whales converge on same asset/direction within 5 minutes
2. **Funding Sniper** — Harvests funding payments during extreme rates (>0.01%/hour = ~87% APR). Positive funding -> short to collect; negative -> long to collect. Momentum filter reduces confidence when price moved >1% in funding-causing direction
3. **Liquidation Rider** — Detects cascade patterns (>$100K volume, >10 trades, >0.5% price move in 60s). Pre-cascade: position when large accounts within 2% of liquidation. Post-cascade: fade the move after exhaustion

## Architecture
```
WebSocket streams (trades, assetCtx, allMids)
         |
    3 Strategy modules -> Signal objects
         |
    SignalCombiner (convergence boost, conflict resolution, Kelly sizing)
         |
    Executor (leverage -> market order -> TP/SL)
         |
    Telegram notification + SQLite logging
```

## How to Start/Stop

```bash
cd /path/to/ref-perp-bot  # or /opt/hlbot on server

# Start
nohup .venv/bin/python -u -m hlbot.cli run > logs/hlbot.log 2>&1 &

# Stop
pkill -f 'hlbot.cli run'

# Check if running
pgrep -f 'hlbot.cli run' && echo "Running" || echo "Stopped"

# Watch logs
tail -f logs/hlbot.log

# Quick status check
.venv/bin/python -m hlbot.cli status

# Trading stats
.venv/bin/python -m hlbot.cli stats
```

## Key Files

| File | Purpose |
|------|---------|
| `.env` | All config (API keys, thresholds) |
| `data/hlbot.db` | SQLite database |
| `logs/hlbot.log` | Runtime logs |
| `hlbot/config.py` | Settings with validation |
| `hlbot/strategies/combiner.py` | Signal combination + position sizing |
| `hlbot/strategies/whale_tracker.py` | Whale wallet tracking via trade stream |
| `hlbot/strategies/funding_sniper.py` | Funding rate harvesting |
| `hlbot/strategies/liquidation_rider.py` | Liquidation cascade trading |
| `hlbot/execution/executor.py` | Order execution via hyperliquid-python-sdk |
| `hlbot/streams/ws_manager.py` | WebSocket stream manager |
| `hlbot/telegram/bot.py` | Telegram alerts ([HL] prefix) |
| `hlbot/analytics/pnl.py` | PnL decomposition (trading, funding, fees) |
| `hlbot/scheduler/scheduler.py` | APScheduler periodic tasks |
| `hlbot/cli.py` | Main CLI entry point + integration |

## Database Tables
- **trades** — Executed trades with PnL decomposition
- **signals** — Generated signals from all strategies
- **whale_wallets** — Tracked whale wallets with scores
- **whale_activity** — Whale trade history
- **funding_snapshots** — Funding rate snapshots
- **liquidation_events** — Detected liquidation events
- **portfolio_snapshots** — Portfolio state over time

## Scheduled Jobs
- Portfolio snapshot + PnL update: every 5 minutes (batched per-asset, not per-trade)
- Predicted funding rates: every 5 minutes
- Liquidatable positions check: every 5 minutes
- Exchange-to-DB reconciliation: every 2 minutes (closes stale DB trades + deduplicates)
- Whale wallet score update: every 30 minutes
- Dead man's switch refresh: every 30 minutes (2400s timeout, 10 min buffer)
- Daily report: 23:59 ET

## Hyperliquid API Notes
- **SDK**: `hyperliquid-python-sdk` (synchronous, wrapped in `asyncio.to_thread`)
- **Base URL**: `https://api.hyperliquid.xyz` (mainnet)
- **WebSocket**: `wss://api.hyperliquid.xyz/ws`
- **Trading is gasless**
- **API wallet auth**: Sign with API wallet key, set `account_address` to main wallet
- **Rate limits**: 1200 weight/min (REST), 1000 subscriptions (WS)
- **Trade stream `users` field** = [buyer, seller] — enables whale tracking
- **Funding**: Hourly settlement, peer-to-peer, capped at 4%/hour
- **`predictedFundings`** format: `[[coin, [[venue_name, {fundingRate: ...}], ...]], ...]` — prefer "HlPerp" venue
- **`liquidatable`** endpoint: accounts near liquidation
- **`scheduleCancel`**: Dead man's switch for unattended bots — timeout MUST exceed refresh interval or it cancels TP/SL orders
- **Unified account equity**: spot USDC "hold" IS the perps margin — do NOT add spot total + perps accountValue (double-counts). Correct: `equity = (spot_total - spot_hold) + perps_accountValue`
- **`totalNtlPos`** is total notional position value, NOT unrealized PnL — use per-position `unrealizedPnl` instead
- **`userFunding`** endpoint returns max 500 entries, must paginate by advancing `startTime`
- **`get_open_positions` on 429**: must return cached positions, not empty list, or the combiner bypasses max-position limit
- **Unified account**: Spot USDC serves as perps margin directly — no transfers needed between spot and perps wallets

## Stack
Python 3.12, hyperliquid-python-sdk, websockets, httpx, aiosqlite, structlog, python-telegram-bot, APScheduler, typer, pydantic-settings

## Code Patterns
- Async throughout (asyncio)
- `Exchange` class for orders (sync, wrapped in `asyncio.to_thread`)
- `httpx.AsyncClient` for info endpoint queries
- `websockets` for streaming data
- structlog for all logging
- Dataclasses (not Pydantic) for domain objects
- Signal -> CombinedSignal -> Executor pipeline

## Telegram
- All messages prefixed with `[HL]` to distinguish from other bot messages
- Trade opened/closed notifications + daily report at 23:59 ET
