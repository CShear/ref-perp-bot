from __future__ import annotations

import asyncio
import math
import time
import uuid

import httpx
import structlog
from eth_account import Account
from hyperliquid.exchange import Exchange
from hyperliquid.info import Info
from hyperliquid.utils import constants

from hlbot.config import settings
from hlbot.data.models import PortfolioState, Side, Trade, TradeStatus

log = structlog.get_logger()


def _round_sig(price: float, sig_figs: int = 5) -> float:
    """Round price to N significant figures (Hyperliquid requirement)."""
    if price == 0:
        return 0.0
    magnitude = math.floor(math.log10(abs(price)))
    factor = 10 ** (sig_figs - 1 - magnitude)
    return round(price * factor) / factor


class Executor:
    """Async order executor wrapping hyperliquid-python-sdk."""

    def __init__(self) -> None:
        self._exchange: Exchange | None = None
        self._info: Info | None = None
        self._http: httpx.AsyncClient | None = None
        self._meta: dict | None = None
        self._sz_decimals: dict[str, int] = {}
        # Cached last-known positions to avoid returning [] on API failure
        self._cached_positions: list[dict] = []
        self._cached_positions_time: float = 0.0

    async def initialize(self) -> None:
        if not settings.hl_private_key:
            log.warning("executor_no_key", msg="No private key configured, running in read-only mode")
            self._http = httpx.AsyncClient(timeout=30)
            await self._load_meta()
            return

        wallet = Account.from_key(settings.hl_private_key)
        base_url = settings.base_url

        self._exchange = await asyncio.to_thread(
            Exchange, wallet, base_url, account_address=settings.hl_account_address
        )
        self._info = Info(base_url, skip_ws=True)
        self._http = httpx.AsyncClient(timeout=30)

        await self._load_meta()
        log.info(
            "executor_initialized",
            account=settings.hl_account_address[:10] + "...",
            testnet=settings.hl_use_testnet,
        )

    async def _load_meta(self) -> None:
        try:
            resp = await self._post_info({"type": "meta"})
            self._meta = resp
            if resp and "universe" in resp:
                for asset_info in resp["universe"]:
                    self._sz_decimals[asset_info["name"]] = asset_info.get("szDecimals", 3)
                log.info("meta_loaded", assets=len(self._sz_decimals))
        except Exception:
            log.exception("meta_load_failed")

    async def _post_info(self, payload: dict, retries: int = 3) -> dict | list | None:
        """POST to Hyperliquid info endpoint with exponential backoff on 429."""
        delay = 1.0
        for attempt in range(retries):
            try:
                resp = await self._http.post(f"{settings.base_url}/info", json=payload)
                if resp.status_code == 429:
                    if attempt < retries - 1:
                        log.warning(
                            "info_rate_limited",
                            payload_type=payload.get("type"),
                            attempt=attempt + 1,
                            retry_in=delay,
                        )
                        await asyncio.sleep(delay)
                        delay *= 2
                        continue
                    log.error("info_rate_limited_exhausted", payload_type=payload.get("type"))
                    return None
                resp.raise_for_status()
                return resp.json()
            except httpx.HTTPStatusError:
                if attempt < retries - 1:
                    await asyncio.sleep(delay)
                    delay *= 2
                    continue
                log.exception("info_request_failed", payload_type=payload.get("type"))
                return None
            except Exception:
                log.exception("info_request_failed", payload_type=payload.get("type"))
                return None
        return None

    async def get_portfolio_state(self) -> PortfolioState:
        # Hyperliquid unified accounts: spot USDC is the collateral for perps.
        # The spot "hold" amount IS the perps margin, so we must not double-count.
        # True equity = spot USDC (free) + perps accountValue
        #             = (spot total - spot hold) + perps accountValue
        data = await self._post_info({
            "type": "clearinghouseState",
            "user": settings.hl_account_address,
        })
        spot_data = await self._post_info({
            "type": "spotClearinghouseState",
            "user": settings.hl_account_address,
        })

        if not data:
            return PortfolioState()

        margin = data.get("marginSummary", {})
        positions = data.get("assetPositions", [])

        perps_account_value = float(margin.get("accountValue", 0))
        total_margin_used = float(margin.get("totalMarginUsed", 0))

        # Spot USDC: "total" includes held margin, "hold" is what's locked for perps
        spot_usdc_total = 0.0
        spot_usdc_hold = 0.0
        if spot_data:
            for bal in spot_data.get("balances", []):
                if bal.get("coin") == "USDC":
                    spot_usdc_total = float(bal.get("total", 0))
                    spot_usdc_hold = float(bal.get("hold", 0))
                    break

        spot_free = spot_usdc_total - spot_usdc_hold

        # Sum actual unrealized PnL from individual positions
        unrealized_pnl = 0.0
        open_count = 0
        for p in positions:
            pos = p["position"]
            if float(pos["szi"]) != 0:
                open_count += 1
                unrealized_pnl += float(pos.get("unrealizedPnl", 0))

        return PortfolioState(
            equity=spot_free + perps_account_value,
            available_balance=spot_free + perps_account_value - total_margin_used,
            total_margin_used=total_margin_used,
            unrealized_pnl=unrealized_pnl,
            open_position_count=open_count,
            timestamp=time.time(),
        )

    async def get_all_mids(self) -> dict[str, float]:
        data = await self._post_info({"type": "allMids"})
        if not data:
            return {}
        return {k: float(v) for k, v in data.items()}

    async def get_open_positions(self) -> list[dict]:
        data = await self._post_info({
            "type": "clearinghouseState",
            "user": settings.hl_account_address,
        })
        if not data:
            # Return cached positions instead of empty list to prevent
            # the combiner from thinking there are 0 positions and opening more
            if self._cached_positions:
                log.warning(
                    "using_cached_positions",
                    count=len(self._cached_positions),
                    age_seconds=round(time.time() - self._cached_positions_time),
                )
            return list(self._cached_positions)

        positions = []
        for p in data.get("assetPositions", []):
            pos = p["position"]
            szi = float(pos["szi"])
            if szi == 0:
                continue
            positions.append({
                "asset": pos["coin"],
                "side": "buy" if szi > 0 else "sell",
                "size": abs(szi),
                "size_usd": abs(szi) * float(pos.get("positionValue", 0)) / abs(szi) if szi != 0 else 0,
                "entry_price": float(pos.get("entryPx", 0)),
                "unrealized_pnl": float(pos.get("unrealizedPnl", 0)),
                "leverage": float(pos.get("leverage", {}).get("value", 1)) if isinstance(pos.get("leverage"), dict) else 1,
                "liquidation_price": float(pos.get("liquidationPx", 0)) if pos.get("liquidationPx") else None,
                "margin_used": float(pos.get("marginUsed", 0)),
            })

        # Update cache
        self._cached_positions = list(positions)
        self._cached_positions_time = time.time()

        return positions

    async def get_predicted_fundings(self) -> list[dict]:
        data = await self._post_info({"type": "predictedFundings"})
        if not data:
            return []
        results = []
        for item in data:
            if isinstance(item, list) and len(item) >= 2:
                coin = item[0]
                venues = item[1]
                if not isinstance(venues, list):
                    continue
                # Find HlPerp venue (Hyperliquid's own funding rate)
                hl_rate = None
                for venue in venues:
                    if isinstance(venue, list) and len(venue) >= 2:
                        venue_name, venue_data = venue[0], venue[1]
                        if isinstance(venue_data, dict) and venue_name == "HlPerp":
                            hl_rate = float(venue_data.get("fundingRate", 0))
                            break
                # Fallback to first venue if HlPerp not found
                if hl_rate is None and venues:
                    first = venues[0]
                    if isinstance(first, list) and len(first) >= 2 and isinstance(first[1], dict):
                        hl_rate = float(first[1].get("fundingRate", 0))
                if hl_rate is not None:
                    results.append({"coin": coin, "predicted_rate": hl_rate})
        return results

    async def transfer_spot_to_perp(self, amount: float) -> dict | None:
        """Transfer USDC from spot wallet to perps wallet."""
        if not self._exchange:
            log.error("executor_no_exchange")
            return None
        try:
            result = await asyncio.to_thread(
                self._exchange.usd_class_transfer, int(amount * 1e6), True  # to_perp=True
            )
            log.info("spot_to_perp_transfer", amount=amount, result=result)
            return result
        except Exception:
            log.exception("spot_to_perp_transfer_failed", amount=amount)
            return None

    async def get_liquidatable(self) -> list[dict]:
        data = await self._post_info({"type": "liquidatable"})
        if not data:
            return []
        return data if isinstance(data, list) else []

    async def get_funding_history(self, coin: str, hours: int = 24) -> list[dict]:
        start_time = int((time.time() - hours * 3600) * 1000)
        data = await self._post_info({
            "type": "fundingHistory",
            "coin": coin,
            "startTime": start_time,
        })
        return data if isinstance(data, list) else []

    async def get_asset_ctxs(self) -> dict[str, dict]:
        data = await self._post_info({"type": "metaAndAssetCtxs"})
        if not data or not isinstance(data, list) or len(data) < 2:
            return {}
        meta = data[0]
        ctxs = data[1]
        result = {}
        universe = meta.get("universe", [])
        for i, ctx in enumerate(ctxs):
            if i < len(universe):
                coin = universe[i]["name"]
                result[coin] = ctx
        return result

    async def get_user_fills(self, hours: int = 1) -> list[dict]:
        start_time = int((time.time() - hours * 3600) * 1000)
        data = await self._post_info({
            "type": "userFillsByTime",
            "user": settings.hl_account_address,
            "startTime": start_time,
        })
        return data if isinstance(data, list) else []

    async def get_recent_close_fill(self, asset: str, lookback_ms: int = 300_000) -> float | None:
        """Get the fill price of a recent closing trade for an asset.

        Looks back ``lookback_ms`` (default 5 min) for a reduce-only fill.
        Returns the average fill price, or None if not found.
        """
        start_time = int(time.time() * 1000) - lookback_ms
        fills = await self._post_info({
            "type": "userFillsByTime",
            "user": settings.hl_account_address,
            "startTime": start_time,
        })
        if not fills or not isinstance(fills, list):
            return None
        # Find closing fills for this asset (most recent first)
        asset_fills = [
            f for f in fills
            if f.get("coin") == asset and f.get("dir", "").startswith("Close")
        ]
        if not asset_fills:
            return None
        # If multiple fills (partial), compute weighted average
        total_notional = 0.0
        total_size = 0.0
        for f in asset_fills:
            px = float(f.get("px", 0))
            sz = float(f.get("sz", 0))
            total_notional += px * sz
            total_size += sz
        if total_size > 0:
            return total_notional / total_size
        return None

    async def get_open_trigger_orders(self) -> dict[str, list[dict]]:
        """Get all open trigger orders grouped by asset.

        Returns dict like {"BTC": [{"type": "sl", "triggerPx": ...}, ...]}
        """
        if not self._info:
            return {}
        try:
            orders = await asyncio.to_thread(
                self._info.frontend_open_orders, settings.hl_account_address
            )
            result: dict[str, list[dict]] = {}
            for o in orders:
                coin = o.get("coin", "")
                order_type = o.get("orderType", "")
                trigger_px = o.get("triggerPx")
                if trigger_px:
                    if coin not in result:
                        result[coin] = []
                    result[coin].append({
                        "type": "sl" if "Stop" in order_type else "tp",
                        "triggerPx": float(trigger_px),
                        "sz": float(o.get("sz", 0)),
                        "oid": o.get("oid"),
                    })
            return result
        except Exception:
            log.exception("get_open_trigger_orders_failed")
            return {}

    async def open_position(
        self,
        asset: str,
        side: Side,
        size_usd: float,
        leverage: int | None = None,
        stop_loss_pct: float | None = 0.03,
        take_profit_pct: float | None = 0.06,
    ) -> Trade | None:
        if not self._exchange:
            log.error("executor_no_exchange", msg="Exchange not initialized")
            return None

        if size_usd < settings.min_order_notional:
            log.warning("order_too_small", size_usd=size_usd, min=settings.min_order_notional)
            return None

        mids = await self.get_all_mids()
        price = mids.get(asset)
        if not price:
            log.error("no_price", asset=asset)
            return None

        lev = leverage or settings.default_leverage
        sz_decimals = self._sz_decimals.get(asset, 3)
        size = round(size_usd / price, sz_decimals)

        if size == 0:
            log.warning("size_rounds_to_zero", asset=asset, size_usd=size_usd, price=price)
            return None

        is_buy = side == Side.BUY
        slippage = 0.03  # 3% slippage tolerance for market orders

        trade = Trade(
            id=str(uuid.uuid4())[:12],
            asset=asset,
            side=side,
            size=size,
            size_usd=size_usd,
            leverage=lev,
            status=TradeStatus.PENDING,
            opened_at=time.time(),
        )

        try:
            # Set leverage
            await asyncio.to_thread(
                self._exchange.update_leverage, lev, asset, True  # cross margin
            )

            # Place market order
            result = await asyncio.to_thread(
                self._exchange.market_open, asset, is_buy, size, price, slippage
            )

            if result and result.get("status") == "ok":
                statuses = result.get("response", {}).get("data", {}).get("statuses", [])
                if statuses and "filled" in statuses[0]:
                    fill_info = statuses[0]["filled"]
                    trade.entry_price = float(fill_info.get("avgPx", price))
                    trade.entry_order_id = fill_info.get("oid", "")
                    trade.status = TradeStatus.OPEN
                    trade.slippage = abs(trade.entry_price - price) / price

                    # Calculate fees (taker: 0.045%)
                    trade.fees_paid = size_usd * 0.00045

                    log.info(
                        "position_opened",
                        asset=asset,
                        side=side.value,
                        size=size,
                        size_usd=size_usd,
                        entry_price=trade.entry_price,
                        leverage=lev,
                        slippage_pct=round(trade.slippage * 100, 4),
                    )

                    # Set TP/SL with retry
                    if stop_loss_pct:
                        sl_price = trade.entry_price * (1 - stop_loss_pct) if is_buy else trade.entry_price * (1 + stop_loss_pct)
                        trade.stop_loss_price = _round_sig(sl_price)
                        sl_placed = False
                        for attempt in range(3):
                            try:
                                result_sl = await asyncio.to_thread(
                                    self._exchange.order,
                                    asset, not is_buy, size, trade.stop_loss_price,
                                    {"trigger": {"triggerPx": trade.stop_loss_price, "isMarket": True, "tpsl": "sl"}},
                                    True,  # reduce_only
                                )
                                if result_sl and result_sl.get("status") == "ok":
                                    sl_placed = True
                                    break
                                log.warning("sl_order_rejected", asset=asset, attempt=attempt + 1, result=result_sl)
                            except Exception:
                                log.exception("sl_order_failed", asset=asset, attempt=attempt + 1)
                            if attempt < 2:
                                await asyncio.sleep(0.5)
                        if not sl_placed:
                            log.error("sl_order_all_retries_failed", asset=asset, sl_price=trade.stop_loss_price)

                    if take_profit_pct:
                        tp_price = trade.entry_price * (1 + take_profit_pct) if is_buy else trade.entry_price * (1 - take_profit_pct)
                        trade.take_profit_price = _round_sig(tp_price)
                        tp_placed = False
                        for attempt in range(3):
                            try:
                                result_tp = await asyncio.to_thread(
                                    self._exchange.order,
                                    asset, not is_buy, size, trade.take_profit_price,
                                    {"trigger": {"triggerPx": trade.take_profit_price, "isMarket": True, "tpsl": "tp"}},
                                    True,  # reduce_only
                                )
                                if result_tp and result_tp.get("status") == "ok":
                                    tp_placed = True
                                    break
                                log.warning("tp_order_rejected", asset=asset, attempt=attempt + 1, result=result_tp)
                            except Exception:
                                log.exception("tp_order_failed", asset=asset, attempt=attempt + 1)
                            if attempt < 2:
                                await asyncio.sleep(0.5)
                        if not tp_placed:
                            log.error("tp_order_all_retries_failed", asset=asset, tp_price=trade.take_profit_price)

                    return trade
                else:
                    log.warning("order_not_filled", result=result)
                    trade.status = TradeStatus.FAILED
                    return trade
            else:
                log.error("order_failed", result=result)
                trade.status = TradeStatus.FAILED
                return trade

        except Exception:
            log.exception("open_position_failed", asset=asset, side=side.value)
            trade.status = TradeStatus.FAILED
            return trade

    async def close_position(self, asset: str) -> dict | None:
        if not self._exchange:
            log.error("executor_no_exchange")
            return None

        try:
            mids = await self.get_all_mids()
            price = mids.get(asset, 0)

            result = await asyncio.to_thread(
                self._exchange.market_close, asset
            )

            log.info("position_closed", asset=asset, result=result)
            return result
        except Exception:
            log.exception("close_position_failed", asset=asset)
            return None

    async def place_limit_order(
        self,
        asset: str,
        side: Side,
        size: float,
        price: float,
        post_only: bool = True,
    ) -> dict | None:
        if not self._exchange:
            return None

        notional = size * price
        if notional < settings.min_order_notional:
            log.warning("order_too_small", notional=notional)
            return None

        is_buy = side == Side.BUY
        order_type = {"limit": {"tif": "Alo" if post_only else "Gtc"}}

        try:
            result = await asyncio.to_thread(
                self._exchange.order, asset, is_buy, size, price, order_type
            )
            log.info("limit_order_placed", asset=asset, side=side.value, size=size, price=price)
            return result
        except Exception:
            log.exception("limit_order_failed", asset=asset)
            return None

    async def cancel_all_orders(self, asset: str | None = None) -> None:
        if not self._exchange:
            return

        try:
            open_orders = await asyncio.to_thread(
                self._info.open_orders, settings.hl_account_address
            )
            cancels = []
            for order in open_orders:
                if asset and order.get("coin") != asset:
                    continue
                cancels.append({"coin": order["coin"], "oid": order["oid"]})

            if cancels:
                await asyncio.to_thread(self._exchange.bulk_cancel, cancels)
                log.info("orders_cancelled", count=len(cancels), asset=asset)
        except Exception:
            log.exception("cancel_all_failed")

    async def set_dead_mans_switch(self, seconds: int = 2400) -> None:
        if not self._exchange:
            return

        try:
            cancel_time = int(time.time() * 1000) + seconds * 1000
            await asyncio.to_thread(self._exchange.schedule_cancel, cancel_time)
            log.info("dead_mans_switch_set", seconds=seconds)
        except Exception:
            log.exception("dead_mans_switch_failed")

    async def shutdown(self) -> None:
        if self._http:
            await self._http.aclose()
        log.info("executor_shutdown")
