from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum


class Side(str, Enum):
    BUY = "buy"
    SELL = "sell"


class SignalSource(str, Enum):
    WHALE_TRACKER = "whale_tracker"
    FUNDING_SNIPER = "funding_sniper"
    LIQUIDATION_RIDER = "liquidation_rider"
    MOMENTUM_FUNDING = "momentum_funding"


class TradeStatus(str, Enum):
    PENDING = "pending"
    OPEN = "open"
    CLOSED = "closed"
    CANCELLED = "cancelled"
    FAILED = "failed"


@dataclass
class Signal:
    source: SignalSource
    asset: str
    side: Side
    confidence: float  # 0.0 to 1.0
    suggested_size_usd: float
    reason: str
    metadata: dict = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)


@dataclass
class CombinedSignal:
    asset: str
    side: Side
    confidence: float
    size_usd: float
    sources: list[Signal] = field(default_factory=list)
    timestamp: float = field(default_factory=time.time)


@dataclass
class WhaleWallet:
    address: str
    label: str = ""
    win_rate: float = 0.0
    total_pnl: float = 0.0
    trade_count: int = 0
    avg_return_pct: float = 0.0
    score: float = 0.0
    last_seen: float = 0.0


@dataclass
class WhaleActivity:
    wallet: str
    asset: str
    side: Side
    size_usd: float
    price: float
    timestamp: float
    tx_hash: str = ""


@dataclass
class FundingSnapshot:
    asset: str
    funding_rate: float  # hourly rate
    predicted_rate: float
    open_interest: float
    mark_price: float
    oracle_price: float
    timestamp: float = field(default_factory=time.time)


@dataclass
class LiquidationEvent:
    asset: str
    side: Side  # side being liquidated
    size_usd: float
    price: float
    wallet: str = ""
    timestamp: float = field(default_factory=time.time)


@dataclass
class Trade:
    id: str = ""
    asset: str = ""
    side: Side = Side.BUY
    entry_price: float = 0.0
    exit_price: float | None = None
    size: float = 0.0  # in asset units
    size_usd: float = 0.0  # notional
    leverage: int = 1
    status: TradeStatus = TradeStatus.PENDING
    signal_source: SignalSource = SignalSource.WHALE_TRACKER
    signal_confidence: float = 0.0
    signal_reason: str = ""

    # PnL decomposition
    trading_pnl: float = 0.0  # price movement PnL
    funding_pnl: float = 0.0  # cumulative funding received/paid
    fees_paid: float = 0.0  # taker/maker fees
    rebates_earned: float = 0.0  # maker rebates
    total_pnl: float = 0.0  # net of everything

    # Execution details
    entry_order_id: str = ""
    exit_order_id: str = ""
    stop_loss_price: float | None = None
    take_profit_price: float | None = None
    slippage: float = 0.0  # entry price vs expected price

    # Paper trading
    paper_trade: bool = False

    # Timestamps
    opened_at: float = 0.0
    closed_at: float | None = None

    def compute_total_pnl(self) -> float:
        self.total_pnl = self.trading_pnl + self.funding_pnl - self.fees_paid + self.rebates_earned
        return self.total_pnl


@dataclass
class PortfolioState:
    equity: float = 0.0
    available_balance: float = 0.0
    total_margin_used: float = 0.0
    unrealized_pnl: float = 0.0
    open_position_count: int = 0
    timestamp: float = field(default_factory=time.time)
