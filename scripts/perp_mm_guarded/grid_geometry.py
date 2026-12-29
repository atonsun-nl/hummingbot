"""HIGH Grid Strike geometry from ATR, Bollinger z-score and fees."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal

from .config import AncientFinchCoreConfig, GridDirection


class GridGeometryError(ValueError):
    pass


def _dec(value: object, name: str) -> Decimal:
    if isinstance(value, Decimal):
        number = value
    else:
        if isinstance(value, float) and not math.isfinite(value):
            raise GridGeometryError(f"{name} is not finite")
        number = Decimal(str(value))
    if not number.is_finite():
        raise GridGeometryError(f"{name} is not finite")
    return number


def _clamp(value: Decimal, lower: Decimal, upper: Decimal) -> Decimal:
    return max(lower, min(upper, value))


@dataclass(frozen=True)
class GridGeometry:
    direction: GridDirection
    start_price: Decimal
    end_price: Decimal
    limit_price: Decimal
    stop_exit_price: Decimal
    min_spread_between_orders: Decimal
    take_profit: Decimal
    depth_multiplier: Decimal
    execution_mid: Decimal
    natr: Decimal
    round_trip_fee: Decimal


def calculate_grid_geometry(
    config: AncientFinchCoreConfig,
    direction: GridDirection | str,
    execution_mid: object,
    natr: object,
    bb_zscore: object,
    tick_size: object,
    open_fee: object,
    close_fee: object,
) -> GridGeometry:
    side = direction if isinstance(direction, GridDirection) else GridDirection(str(direction))
    price = _dec(execution_mid, "execution_mid")
    atr_frac = _dec(natr, "natr")
    zscore = _dec(bb_zscore, "bb_zscore")
    tick = _dec(tick_size, "tick_size")
    if price <= 0 or tick <= 0:
        raise GridGeometryError("execution mid and tick size must be positive")
    if atr_frac < 0:
        raise GridGeometryError("NATR must be non-negative")

    g = _clamp(
        config.grid_depth_min + config.grid_depth_z_slope * abs(zscore),
        config.grid_depth_min,
        config.grid_depth_max,
    )
    open_rate = max(_dec(open_fee, "open_fee"), Decimal("0"))
    close_rate = max(_dec(close_fee, "close_fee"), Decimal("0"))
    round_trip = open_rate + close_rate
    min_spread = max(config.grid_min_spread_ticks * tick / price, config.grid_min_spread_atr * atr_frac)
    take_profit = max(config.grid_take_profit_atr * atr_frac, round_trip + config.execution_edge_buffer)

    if side == GridDirection.LONG:
        start = price * (Decimal("1") - config.grid_far_atr * atr_frac * g)
        end = price * (Decimal("1") + config.grid_near_atr * atr_frac)
        limit = price * (Decimal("1") - config.grid_stop_atr * atr_frac * g)
        stop = limit * (Decimal("1") - config.stop_slippage_buffer)
        if not (limit < start < end):
            raise GridGeometryError("LONG grid must satisfy limit < start < end")
    else:
        start = price * (Decimal("1") - config.grid_near_atr * atr_frac)
        end = price * (Decimal("1") + config.grid_far_atr * atr_frac * g)
        limit = price * (Decimal("1") + config.grid_stop_atr * atr_frac * g)
        stop = limit * (Decimal("1") + config.stop_slippage_buffer)
        if not (start < end < limit):
            raise GridGeometryError("SHORT grid must satisfy start < end < limit")

    for name, value in (
        ("start_price", start),
        ("end_price", end),
        ("limit_price", limit),
        ("stop_exit_price", stop),
        ("min_spread_between_orders", min_spread),
        ("take_profit", take_profit),
    ):
        if not value.is_finite() or value <= 0:
            raise GridGeometryError(f"{name} must be finite and positive")

    return GridGeometry(
        direction=side,
        start_price=start,
        end_price=end,
        limit_price=limit,
        stop_exit_price=stop,
        min_spread_between_orders=min_spread,
        take_profit=take_profit,
        depth_multiplier=g,
        execution_mid=price,
        natr=atr_frac,
        round_trip_fee=round_trip,
    )
