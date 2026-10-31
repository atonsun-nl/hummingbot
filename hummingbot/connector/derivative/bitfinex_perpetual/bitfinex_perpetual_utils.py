from decimal import Decimal

from pydantic import ConfigDict, Field, SecretStr

from hummingbot.client.config.config_data_types import BaseConnectorConfigMap
from hummingbot.core.data_type.trade_fee import TradeFeeSchema

CENTRALIZED = True
EXAMPLE_PAIR = "BTC-USDT"
# Published derivatives fees on Bitfinex; actual fills always use the venue's executed fee.
DEFAULT_FEES = TradeFeeSchema(maker_percent_fee_decimal=Decimal("0"), taker_percent_fee_decimal=Decimal("0"))


def hb_currency(currency: str) -> str:
    if currency == "USTF0":
        return "USDT"
    if currency.endswith("F0"):
        return currency[:-2]
    return currency


def trading_pair_from_symbol(symbol: str) -> str:
    raw = symbol[1:] if symbol.startswith("t") else symbol
    if ":" in raw:
        parts = raw.split(":")
    else:
        raise ValueError(f"Unsupported Bitfinex perpetual symbol format {symbol}")
    if len(parts) != 2 or not all(parts):
        raise ValueError(f"Invalid Bitfinex perpetual symbol {symbol}")
    base = hb_currency(parts[0])
    quote = hb_currency(parts[1])
    return f"{base}-{quote}"


def exchange_symbol_from_trading_pair(trading_pair: str) -> str:
    parts = trading_pair.split("-")
    if len(parts) != 2:
        raise ValueError(f"Invalid trading pair format {trading_pair}")
    base = parts[0] + "F0"
    quote = "USTF0" if parts[1] == "USDT" else parts[1] + "F0"
    return f"t{base}:{quote}"


def price_quantum(price) -> Decimal:
    price = Decimal(str(price))
    if not price.is_finite() or price <= 0:
        raise ValueError("Price must be finite and positive")
    return max(Decimal("1e-8"), Decimal(1).scaleb(price.adjusted() - 4))


class BitfinexPerpetualConfigMap(BaseConnectorConfigMap):
    connector: str = "bitfinex_perpetual"
    bitfinex_perpetual_api_key: SecretStr = Field(
        default=...,
        json_schema_extra={
            "prompt": "Enter your Bitfinex Perpetual API key",
            "is_secure": True,
            "is_connect_key": True,
            "prompt_on_new": True,
        },
    )
    bitfinex_perpetual_secret_key: SecretStr = Field(
        default=...,
        json_schema_extra={
            "prompt": "Enter your Bitfinex Perpetual API secret",
            "is_secure": True,
            "is_connect_key": True,
            "prompt_on_new": True,
        },
    )
    model_config = ConfigDict(title="bitfinex_perpetual")


KEYS = BitfinexPerpetualConfigMap.model_construct()
