# ref-perp-bot

Reference implementation of a perpetual futures trading bot for Hyperliquid.

## Architecture

```
WebSocket Streams ──► 3 Strategies ──► Signal Combiner ──► Executor ──► Telegram
                      │                     │                │
                      ├─ Whale Tracker      ├─ Conflict      ├─ Market orders
                      ├─ Funding Sniper     │  resolution    ├─ TP/SL triggers
                      └─ Liquidation Rider  ├─ Kelly sizing  └─ Dead man's switch
                                            └─ Correlation
                                               group caps
```

### Strategies

**Whale Tracker** — Monitors the trade stream for large ($50K+) trades. When multiple whale wallets converge on the same asset and direction within a 5-minute window, generates a signal. Whale scores decay over time with an activity boost.

**Funding Sniper** — Identifies extreme funding rates and takes the opposite side. When funding is highly positive (longs paying shorts), opens short positions to collect funding. Positions close when funding normalizes.

**Liquidation Rider** — Detects potential liquidation cascades by monitoring liquidatable positions. When large liquidations cluster in one direction, rides the cascade with tight stop-losses.

### Signal Combiner

Merges signals from all three strategies:
- **Convergence boost**: When multiple strategies agree, confidence increases by 10%
- **Conflict resolution**: Opposing signals cancel out
- **Kelly-inspired sizing**: Position size = confidence² × bankroll fraction
- **Correlation groups**: Caps exposure per group (large cap, L1 alt, meme, etc.) at 15%

### Key Design Patterns

- **Async wrapping**: The Hyperliquid SDK is synchronous — all calls are wrapped in `asyncio.to_thread()` to avoid blocking the event loop
- **Dead man's switch**: Auto-closes positions if the bot crashes (2400s timeout)
- **Paper trading**: Signals that would exceed max positions are paper-traded with simulated SL/TP
- **Software SL/TP guard**: Reconciliation loop checks prices against levels every minute

## Stack

- Python 3.12, async throughout
- `hyperliquid-python-sdk` — exchange interaction
- `websockets` — real-time trade stream
- `aiosqlite` — trade/signal persistence
- `structlog` — structured logging
- `python-telegram-bot` — alert notifications
- `APScheduler` — periodic jobs (portfolio updates, funding checks, daily reports)
- `typer` — CLI (`run`, `status`, `stats`)
- `pydantic-settings` — configuration from `.env`

## Quick Start

```bash
git clone https://github.com/CShear/ref-perp-bot.git
cd ref-perp-bot
python -m venv .venv && source .venv/bin/activate
pip install -e .
cp .env.example .env
# Edit .env with your credentials
python -m hlbot.cli run  # or: hlbot run
```

## Configuration

All configuration via `.env` file. See `.env.example` for all available options.

Key settings:
- `BANKROLL` — Starting capital in USD
- `MAX_POSITION_PCT` — Max single position as fraction of bankroll (default 5%)
- `MAX_CONCURRENT_POSITIONS` — Max open positions (default 10)
- `DEFAULT_LEVERAGE` — Leverage multiplier (default 3x)

## Hyperliquid API Notes

- **Unified account**: Spot USDC serves as perps margin — no transfers needed
- **Trade stream**: `users` field = `[buyer, seller]` addresses
- **WS trade side**: "B" = buy, "A" = ask/sell
- **Funding**: Hourly settlement, peer-to-peer, capped at 4%/hour
- **Trading is gasless** — no gas fees on Hyperliquid
- **Min order**: $10 notional
- **Rate limits**: 1200 weight/min REST, 1000 WS subscriptions

## Deployment

```bash
# On your VPS:
git clone https://github.com/CShear/ref-perp-bot.git /opt/hlbot
cd /opt/hlbot
python -m venv .venv && source .venv/bin/activate
pip install -e .
cp .env.example .env && nano .env

# Create systemd service
sudo tee /etc/systemd/system/hlbot.service << SERVICEEOF
[Unit]
Description=Hyperliquid Trading Bot
After=network.target

[Service]
Type=simple
WorkingDirectory=/opt/hlbot
ExecStart=/opt/hlbot/.venv/bin/python -m hlbot.cli run
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
SERVICEEOF

sudo systemctl enable --now hlbot
```

## License

MIT
