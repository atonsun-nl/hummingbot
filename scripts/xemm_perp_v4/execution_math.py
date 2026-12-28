"""Pure Decimal math used by the v4 exit planner."""

from decimal import Decimal
from math import lcm
from typing import Dict


def is_lighter(connector_name: str) -> bool:
    return connector_name.lower() in ("lighter_perpetual", "lighter_perpetual_testnet")


def venue_pair(connector_name: str, pair: str) -> str:
    if is_lighter(connector_name) and pair.endswith("-USDT"):
        return pair[:-4] + "USDC"
    return pair


def scanner_pair(connector_name: str, pair: str) -> str:
    if is_lighter(connector_name) and pair.endswith("-USDC"):
        return pair[:-4] + "USDT"
    return pair


def quote_to_usdt(connector_name: str, pair: str) -> Decimal:
    if not is_lighter(connector_name) or not venue_pair(connector_name, pair).endswith("-USDC"):
        return Decimal("1")
    from hummingbot.core.rate_oracle.rate_oracle import RateOracle

    # MarketDataProvider refreshes this pair every 60 seconds.
    rate = RateOracle.get_instance().get_fresh_pair_rate("USDC-USDT", max_age=120)
    if rate is None or not rate.is_finite() or rate <= 0:
        raise ValueError("USDC-USDT conversion rate unavailable")
    return rate


def common_base_amount(amount: Decimal, increments) -> Decimal:
    """Round down to a quantity valid on every venue's base lot grid."""
    increments = tuple(Decimal(str(step)) for step in increments)
    if not increments or any(not step.is_finite() or step <= 0 for step in increments):
        raise ValueError("Invalid base lot increment")
    scale = 10 ** max(0, max(-step.as_tuple().exponent for step in increments))
    quantum = Decimal(lcm(*(int(step * scale) for step in increments))) / Decimal(scale)
    return (amount // quantum) * quantum


def round_trip_projection(
    *,
    amount: Decimal,
    maker_entry: Decimal,
    taker_entry: Decimal,
    maker_exit: Decimal,
    taker_exit: Decimal,
    maker_is_long: bool,
    entry_fee: Decimal,
    maker_exit_cost_rate: Decimal,
    taker_exit_cost_rate: Decimal,
    maker_closed_base: Decimal = Decimal("0"),
    taker_closed_base: Decimal = Decimal("0"),
    maker_closed_quote: Decimal = Decimal("0"),
    taker_closed_quote: Decimal = Decimal("0"),
    paid_close_fees: Decimal = Decimal("0"),
    maker_amount: Decimal = None,
    taker_amount: Decimal = None,
) -> Dict[str, Decimal]:
    maker_amount = amount if maker_amount is None else maker_amount
    taker_amount = amount if taker_amount is None else taker_amount
    maker_remaining = max(Decimal("0"), maker_amount - maker_closed_base)
    taker_remaining = max(Decimal("0"), taker_amount - taker_closed_base)
    maker_quote = maker_closed_quote + maker_remaining * maker_exit
    taker_quote = taker_closed_quote + taker_remaining * taker_exit
    gross = maker_quote - maker_amount * maker_entry + taker_amount * taker_entry - taker_quote
    if not maker_is_long:
        gross = -gross
    close_fee = paid_close_fees + (
        maker_remaining * maker_exit * maker_exit_cost_rate
        + taker_remaining * taker_exit * taker_exit_cost_rate
    )
    net = gross - entry_fee - close_fee
    basis = amount * maker_entry
    return {
        "gross": gross,
        "entry_fee": entry_fee,
        "close_fee": close_fee,
        "net": net,
        "net_pct": net / basis if basis > 0 else Decimal("0"),
    }


def maker_exit_for_target(
    *,
    amount: Decimal,
    maker_entry: Decimal,
    taker_entry: Decimal,
    taker_exit: Decimal,
    maker_is_long: bool,
    entry_fee: Decimal,
    maker_exit_fee_rate: Decimal,
    taker_exit_cost_rate: Decimal,
    target_net_pct: Decimal,
    maker_closed_base: Decimal = Decimal("0"),
    taker_closed_base: Decimal = Decimal("0"),
    maker_closed_quote: Decimal = Decimal("0"),
    taker_closed_quote: Decimal = Decimal("0"),
    paid_close_fees: Decimal = Decimal("0"),
    maker_amount: Decimal = None,
    taker_amount: Decimal = None,
) -> Decimal:
    maker_amount = amount if maker_amount is None else maker_amount
    if amount <= 0 or maker_closed_base >= maker_amount:
        raise ValueError("amount must be positive")
    target_quote = target_net_pct * amount * maker_entry
    if not maker_exit_fee_rate.is_finite() or maker_exit_fee_rate >= 1:
        raise ValueError("invalid maker exit fee rate")
    intercept = round_trip_projection(
        amount=amount, maker_entry=maker_entry, taker_entry=taker_entry,
        maker_exit=Decimal("0"), taker_exit=taker_exit, maker_is_long=maker_is_long,
        entry_fee=entry_fee, maker_exit_cost_rate=maker_exit_fee_rate,
        taker_exit_cost_rate=taker_exit_cost_rate, maker_closed_base=maker_closed_base,
        taker_closed_base=taker_closed_base, maker_closed_quote=maker_closed_quote,
        taker_closed_quote=taker_closed_quote, paid_close_fees=paid_close_fees,
        maker_amount=maker_amount, taker_amount=taker_amount,
    )["net"]
    slope = (maker_amount - maker_closed_base) * (
        (Decimal("1") if maker_is_long else Decimal("-1")) - maker_exit_fee_rate
    )
    return (target_quote - intercept) / slope
