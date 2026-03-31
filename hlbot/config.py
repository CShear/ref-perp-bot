from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Hyperliquid
    hl_private_key: str = ""
    hl_account_address: str = "0x_YOUR_WALLET_ADDRESS"
    hl_api_wallet_address: str = "0x_YOUR_API_WALLET_ADDRESS"
    hl_use_testnet: bool = False

    # Trading
    bankroll: float = 1000.0
    max_position_pct: float = 0.05
    min_order_notional: float = 10.0
    default_leverage: int = 3
    max_concurrent_positions: int = 10

    # Strategy
    whale_tracker_enabled: bool = True
    funding_sniper_enabled: bool = True
    liquidation_rider_enabled: bool = True
    tracked_assets: str = "BTC,ETH,SOL,HYPE,ARB,DOGE,WIF,PEPE,SUI,AVAX"

    # Telegram
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""

    # Logging
    log_level: str = "INFO"

    @property
    def tracked_asset_list(self) -> list[str]:
        return [a.strip() for a in self.tracked_assets.split(",") if a.strip()]

    @property
    def base_url(self) -> str:
        if self.hl_use_testnet:
            return "https://api.hyperliquid-testnet.xyz"
        return "https://api.hyperliquid.xyz"

    @property
    def ws_url(self) -> str:
        if self.hl_use_testnet:
            return "wss://api.hyperliquid-testnet.xyz/ws"
        return "wss://api.hyperliquid.xyz/ws"


settings = Settings()
