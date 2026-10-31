"""Grid loss-to-stop sizing by actual candidate levels (never P→limit)."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from decimal import Decimal, ROUND_DOWN
from typing import List, Optional, Sequence

from .config import AncientFinchCoreConfig, GridDirection
from .grid_geometry import GridGeometry


class GridRiskError(ValueError):
    pass


INSUFFICIENT_RISK_BUDGET = "INSUFFICIENT_RISK_BUDGET"
ZERO = Decimal("0")


def _dec(value: object, name: str) -> Decimal:
    if isinstance(value, Decimal):
        number = value
    else:
        if isinstance(value, float) and not math.isfinite(value):
            raise GridRiskError(f"{name} is not finite")
        number = Decimal(str(value))
    if not number.is_finite():
        raise GridRiskError(f"{name} is not finite")
    return number


def quantize_down(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        raise GridRiskError("quantization step must be positive")
    units = (value / step).to_integral_value(rounding=ROUND_DOWN)
    return units * step


def quantize_price(price: Decimal, tick: Decimal) -> Decimal:
    if tick <= 0:
        raise GridRiskError("price tick must be positive")
    units = (price / tick).to_integral_value(rounding=ROUND_DOWN)
    quantized = units * tick
    if quantized <= 0:
        raise GridRiskError("quantized price must be positive")
    return quantized


@dataclass(frozen=True)
class CandidateLevel:
    entry_price: Decimal
    amount_base: Decimal

    @property
    def notional_quote(self) -> Decimal:
        return self.entry_price * self.amount_base


@dataclass(frozen=True)
class PositionLot:
    side: GridDirection | str
    amount_base: Decimal
    cost_basis: Decimal
    entry_fees_quote: Decimal
    funding_pnl_quote: Decimal

    @property
    def direction(self) -> GridDirection:
        return self.side if isinstance(self.side, GridDirection) else GridDirection(str(self.side))


@dataclass
class GridRiskResult:
    accepted: bool
    reason_code: Optional[str]
    levels: List[CandidateLevel] = field(default_factory=list)
    candidate_total_amount_quote: Decimal = ZERO
    final_total_amount_quote: Decimal = ZERO
    candidate_new_grid_loss_to_stop_quote: Decimal = ZERO
    final_grid_loss_to_stop_quote: Decimal = ZERO
    parent_cycle_reserved_loss_quote: Decimal = ZERO
    remaining_grid_risk_quote: Decimal = ZERO
    existing_grid_position_risk_to_stop_quote: Decimal = ZERO
    scale: Decimal = ZERO
    available_grid_allocation: Decimal = ZERO
    available_strategy_exposure: Decimal = ZERO


def position_lot_risk_to_stop(
    lot: PositionLot,
    stop_exit_price: Decimal,
    expected_close_fee_rate: Decimal,
) -> Decimal:
    q = lot.amount_base
    if q < 0:
        raise GridRiskError("lot amount_base must be >= 0")
    stop = _dec(stop_exit_price, "stop_exit_price")
    close_rate = max(_dec(expected_close_fee_rate, "expected_close_fee_rate"), ZERO)
    exit_fee = q * stop * close_rate
    if lot.direction == GridDirection.LONG:
        raw = q * (lot.cost_basis - stop) + lot.entry_fees_quote + exit_fee - lot.funding_pnl_quote
    else:
        raw = q * (stop - lot.cost_basis) + lot.entry_fees_quote + exit_fee - lot.funding_pnl_quote
    return max(raw, ZERO)


def candidate_loss_to_stop(
    levels: Sequence[CandidateLevel],
    geometry: GridGeometry,
    expected_open_fee_rate: Decimal,
    expected_close_fee_rate: Decimal,
) -> Decimal:
    open_rate = max(_dec(expected_open_fee_rate, "expected_open_fee_rate"), ZERO)
    close_rate = max(_dec(expected_close_fee_rate, "expected_close_fee_rate"), ZERO)
    stop = geometry.stop_exit_price
    gross = ZERO
    entry_notional = ZERO
    exit_notional = ZERO
    for level in levels:
        amount = level.amount_base
        if amount <= 0:
            continue
        if geometry.direction == GridDirection.LONG:
            gross += amount * max(level.entry_price - stop, ZERO)
        else:
            gross += amount * max(stop - level.entry_price, ZERO)
        entry_notional += amount * level.entry_price
        exit_notional += amount * stop
    return gross + entry_notional * open_rate + exit_notional * close_rate


def build_candidate_levels(
    geometry: GridGeometry,
    candidate_total_quote: Decimal,
    min_order_notional: Decimal,
    amount_step: Decimal,
    price_tick: Decimal,
    max_levels: int = 3,
) -> List[CandidateLevel]:
    total = _dec(candidate_total_quote, "candidate_total_quote")
    min_notional = _dec(min_order_notional, "min_order_notional")
    if total <= 0:
        return []
    if max_levels <= 0:
        return []
    span = geometry.end_price - geometry.start_price
    if span <= 0:
        raise GridRiskError("grid span must be positive")
    mid = (geometry.start_price + geometry.end_price) / Decimal("2")
    min_abs = geometry.min_spread_between_orders * mid
    if min_abs > 0:
        n_levels = min(max_levels, int(span / min_abs) + 1)
    else:
        n_levels = max_levels
    n_levels = max(1, n_levels)
    quote_each = total / Decimal(n_levels)
    levels: List[CandidateLevel] = []
    used = ZERO
    for i in range(n_levels):
        if n_levels == 1:
            raw_price = geometry.start_price if geometry.direction == GridDirection.LONG else geometry.end_price
        else:
            raw_price = geometry.start_price + span * Decimal(i) / Decimal(n_levels - 1)
        price = quantize_price(raw_price, price_tick)
        if price < geometry.start_price or price > geometry.end_price:
            continue
        remaining = total - used
        level_quote = min(quote_each, remaining)
        amount = quantize_down(level_quote / price, amount_step)
        notional = amount * price
        if amount <= 0 or notional < min_notional:
            continue
        levels.append(CandidateLevel(entry_price=price, amount_base=amount))
        used += notional
        if used >= total:
            break
    return levels


def size_grid(
    config: AncientFinchCoreConfig,
    geometry: GridGeometry,
    strategy_equity_quote: Decimal,
    inherited_inventory_base: Decimal = ZERO,
    inherited_lots: Sequence[PositionLot] = (),
    active_grid_position_base: Decimal = ZERO,
    active_grid_lots: Sequence[PositionLot] = (),
    reserved_grid_entry_notional_quote: Decimal = ZERO,
    other_strategy_exposure_quote: Decimal = ZERO,
    other_reserved_grid_loss_to_stop_quote: Decimal = ZERO,
    min_order_notional: Decimal = Decimal("5"),
    amount_step: Decimal = Decimal("0.0001"),
    price_tick: Decimal = Decimal("0.01"),
    expected_open_fee_rate: Decimal = ZERO,
    expected_close_fee_rate: Decimal = ZERO,
    max_levels: Optional[int] = None,
) -> GridRiskResult:
    equity = _dec(strategy_equity_quote, "strategy_equity_quote")
    if equity <= 0:
        return GridRiskResult(accepted=False, reason_code=INSUFFICIENT_RISK_BUDGET)
    mid = geometry.execution_mid
    inherited_base = abs(_dec(inherited_inventory_base, "inherited_inventory_base"))
    active_base = abs(_dec(active_grid_position_base, "active_grid_position_base"))
    reserved_entry = max(_dec(reserved_grid_entry_notional_quote, "reserved_grid_entry_notional_quote"), ZERO)
    other_exposure = max(_dec(other_strategy_exposure_quote, "other_strategy_exposure_quote"), ZERO)
    other_loss = max(
        _dec(other_reserved_grid_loss_to_stop_quote, "other_reserved_grid_loss_to_stop_quote"),
        ZERO,
    )
    inherited_exposure = inherited_base * mid
    active_exposure = active_base * mid
    available_strategy = max(
        ZERO,
        equity * config.max_strategy_exposure_pct
        - inherited_exposure
        - active_exposure
        - other_exposure
        - reserved_entry,
    )
    available_grid = max(
        ZERO,
        equity * config.max_grid_allocation_pct
        - inherited_exposure
        - active_exposure
        - reserved_entry,
    )
    candidate_total = min(available_grid, available_strategy)
    min_notional = _dec(min_order_notional, "min_order_notional")
    existing_loss = sum(
        (position_lot_risk_to_stop(lot, geometry.stop_exit_price, expected_close_fee_rate) for lot in inherited_lots),
        ZERO,
    ) + sum(
        (position_lot_risk_to_stop(lot, geometry.stop_exit_price, expected_close_fee_rate) for lot in active_grid_lots),
        ZERO,
    )
    risk_budget = equity * config.risk_per_grid_cycle
    remaining_risk = max(ZERO, risk_budget - existing_loss - other_loss)
    result = GridRiskResult(
        accepted=False,
        reason_code=INSUFFICIENT_RISK_BUDGET,
        candidate_total_amount_quote=candidate_total,
        remaining_grid_risk_quote=remaining_risk,
        existing_grid_position_risk_to_stop_quote=existing_loss,
        available_grid_allocation=available_grid,
        available_strategy_exposure=available_strategy,
    )
    if candidate_total < min_notional or remaining_risk <= 0:
        return result

    levels = build_candidate_levels(
        geometry=geometry,
        candidate_total_quote=candidate_total,
        min_order_notional=min_notional,
        amount_step=amount_step,
        price_tick=price_tick,
        max_levels=max_levels if max_levels is not None else config.max_open_orders,
    )
    if not levels:
        return result
    candidate_loss = candidate_loss_to_stop(
        levels, geometry, expected_open_fee_rate, expected_close_fee_rate
    )
    result.candidate_new_grid_loss_to_stop_quote = candidate_loss
    if candidate_loss <= 0 or not candidate_loss.is_finite():
        return result
    scale = min(Decimal("1"), remaining_risk / candidate_loss)
    scaled: List[CandidateLevel] = []
    for level in levels:
        amount = quantize_down(level.amount_base * scale, amount_step)
        if amount <= 0 or amount * level.entry_price < min_notional:
            continue
        scaled.append(CandidateLevel(entry_price=level.entry_price, amount_base=amount))
    if not scaled:
        return result
    final_loss = candidate_loss_to_stop(
        scaled, geometry, expected_open_fee_rate, expected_close_fee_rate
    )
    final_notional = sum((level.notional_quote for level in scaled), ZERO)
    if (
        final_notional < min_notional
        or not final_loss.is_finite()
        or final_loss + existing_loss + other_loss > risk_budget
    ):
        return result
    return GridRiskResult(
        accepted=True,
        reason_code=None,
        levels=scaled,
        candidate_total_amount_quote=candidate_total,
        final_total_amount_quote=final_notional,
        candidate_new_grid_loss_to_stop_quote=candidate_loss,
        final_grid_loss_to_stop_quote=final_loss,
        parent_cycle_reserved_loss_quote=final_loss,
        remaining_grid_risk_quote=remaining_risk,
        existing_grid_position_risk_to_stop_quote=existing_loss,
        scale=scale,
        available_grid_allocation=available_grid,
        available_strategy_exposure=available_strategy,
    )
