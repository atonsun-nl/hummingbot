from decimal import Decimal

from pydantic import ConfigDict, Field, SecretStr

from hummingbot.client.config.config_data_types import BaseConnectorConfigMap
from hummingbot.core.data_type.trade_fee import TradeFeeSchema

CENTRALIZED = True
EXAMPLE_PAIR = "BTC-USDT"
# Published spot fees as of 2026-10-24; actual fills always use the venue's fee.
DEFAULT_FEES = TradeFeeSchema(maker_percent_fee_decimal=Decimal("0"), taker_percent_fee_decimal=Decimal("0"))


def hb_currency(currency):
    return {"UST": "USDT"}.get(currency, currency)


def trading_pair_from_symbol(symbol):
    raw = symbol[1:] if symbol.startswith("t") else symbol
    if ":" in raw:
        parts = raw.split(":")
    elif len(raw) == 6:
        parts = [raw[:3], raw[3:]]
    else:
        raise ValueError(f"Unsupported Bitfinex symbol {symbol}")
    if len(parts) != 2 or not all(parts):
        raise ValueError(f"Invalid Bitfinex symbol {symbol}")
    return "-".join(hb_currency(part) for part in parts)


def price_quantum(price):
    price = Decimal(str(price))
    if not price.is_finite() or price <= 0:
        raise ValueError("Price must be finite and positive")
    return max(Decimal("1e-8"), Decimal(1).scaleb(price.adjusted() - 4))


class BitfinexConfigMap(BaseConnectorConfigMap):
    connector: str = "bitfinex"
    bitfinex_api_key: SecretStr = Field(
        default=...,
        json_schema_extra={
            "prompt": "Enter your Bitfinex API key",
            "is_secure": True,
            "is_connect_key": True,
            "prompt_on_new": True,
        },
    )
    bitfinex_secret_key: SecretStr = Field(
        default=...,
        json_schema_extra={
            "prompt": "Enter your Bitfinex API secret",
            "is_secure": True,
            "is_connect_key": True,
            "prompt_on_new": True,
        },
    )
    model_config = ConfigDict(title="bitfinex")


KEYS = BitfinexConfigMap.model_construct()
