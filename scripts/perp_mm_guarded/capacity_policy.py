"""State-specific position-capacity calculations for Ancient Finch 2.0.

The functions in this module are deliberately independent from Hummingbot so the
same rules are used by live placement, recovery and the offline backtester.
"""

from dataclasses import dataclass
from decimal import Decimal
from enum import Enum


ZERO = Decimal("0")


class CapacityError(ValueError):
    """Raised when a risk snapshot cannot produce safe capacity bounds."""


@dataclass(frozen=True)
class CapacityBounds:
    lower_quote: Decimal
    upper_quote: Decimal

    def __post_init__(self) -> None:
        if self.lower_quote > self.upper_quote:
            raise CapacityError("lower capacity bound exceeds upper capacity bound")


@dataclass(frozen=True)
class CapacitySnapshot:
    actual_signed_position_base: Decimal
    risk_valuation_price: Decimal
    total_allocation_quote: Decimal
    min_position_pct: Decimal
    max_position_pct: Decimal
    max_abs_position_pct: Decimal
    grid_total_exposure_limit_quote: Decimal
    max_strategy_exposure_quote: Decimal

    def __post_init__(self) -> None:
        positive = {
            "risk_valuation_price": self.risk_valuation_price,
            "max_strategy_exposure_quote": self.max_strategy_exposure_quote,
        }
        for name, value in positive.items():
            if not value.is_finite() or value <= ZERO:
                raise CapacityError(f"{name} must be finite and positive")
        non_negative = {
            "total_allocation_quote": self.total_allocation_quote,
            "grid_total_exposure_limit_quote": self.grid_total_exposure_limit_quote,
        }
        for name, value in non_negative.items():
            if not value.is_finite() or value < ZERO:
                raise CapacityError(f"{name} must be finite and non-negative")

    @property
    def actual_signed_position_quote(self) -> Decimal:
        return self.actual_signed_position_base * self.risk_valuation_price


def _enum_value(value: object) -> str:
    if isinstance(value, Enum):
        return str(value.value)
    return str(value)


def calculate_grid_total_exposure_limit(
    strategy_equity_quote: Decimal,
    max_grid_allocation_pct: Decimal,
    max_strategy_exposure_pct: Decimal,
    other_strategy_exposure_quote: Decimal,
) -> Decimal:
    values = (
        strategy_equity_quote,
        max_grid_allocation_pct,
        max_strategy_exposure_pct,
        other_strategy_exposure_quote,
    )
    if not all(value.is_finite() for value in values):
        raise CapacityError("grid capacity inputs must be finite")
    if strategy_equity_quote <= ZERO:
        raise CapacityError("strategy equity must be positive")
    if min(max_grid_allocation_pct, max_strategy_exposure_pct, other_strategy_exposure_quote) < ZERO:
        raise CapacityError("grid capacity inputs must be non-negative")
    allocation_cap = strategy_equity_quote * max_grid_allocation_pct
    exposure_cap = strategy_equity_quote * max_strategy_exposure_pct - other_strategy_exposure_quote
    return max(ZERO, min(allocation_cap, exposure_cap))


def worst_case_total_exposure_quote(
    actual_signed_position_base: Decimal,
    risk_valuation_price: Decimal,
    reserved_buy_accumulation_quote: Decimal = ZERO,
    reserved_sell_accumulation_quote: Decimal = ZERO,
) -> Decimal:
    """Return the largest absolute exposure after any same-side entry fills.

    Reduction reservations are deliberately excluded: the net-position guard
    caps their aggregate amount at the reconciled position, so they cannot
    increase its absolute value or cross through zero.  Opposite resting entry
    orders are evaluated independently instead of being allowed to offset.
    """

    values = (
        actual_signed_position_base,
        risk_valuation_price,
        reserved_buy_accumulation_quote,
        reserved_sell_accumulation_quote,
    )
    if not all(value.is_finite() for value in values):
        raise CapacityError("exposure inputs must be finite")
    if risk_valuation_price <= ZERO:
        raise CapacityError("risk valuation price must be positive")
    if min(reserved_buy_accumulation_quote, reserved_sell_accumulation_quote) < ZERO:
        raise CapacityError("reserved accumulation exposure cannot be negative")
    actual_quote = actual_signed_position_base * risk_valuation_price
    return max(
        abs(actual_quote + reserved_buy_accumulation_quote),
        abs(actual_quote - reserved_sell_accumulation_quote),
    )


def reduction_to_neutral_base(
    actual_signed_position_base: Decimal,
    neutral_target_signed_base: Decimal,
    inventory_epsilon: Decimal = Decimal("1e-12"),
) -> Decimal:
    """Return a reduction-only amount toward a signed neutral target.

    A target across zero is clipped at zero, and a target farther into the
    current side produces no order.  The result can therefore never accumulate
    exposure or reverse the reconciled position.
    """

    values = (actual_signed_position_base, neutral_target_signed_base, inventory_epsilon)
    if not all(value.is_finite() for value in values):
        raise CapacityError("neutral reduction inputs must be finite")
    if inventory_epsilon < ZERO:
        raise CapacityError("inventory epsilon cannot be negative")
    if actual_signed_position_base > inventory_epsilon:
        retained = min(actual_signed_position_base, max(ZERO, neutral_target_signed_base))
        return max(ZERO, actual_signed_position_base - retained)
    if actual_signed_position_base < -inventory_epsilon:
        actual_abs = abs(actual_signed_position_base)
        retained_abs = min(actual_abs, max(ZERO, -neutral_target_signed_base))
        return max(ZERO, actual_abs - retained_abs)
    return ZERO


def policy_bounds(policy_id: object, snapshot: CapacitySnapshot) -> CapacityBounds:
    policy = _enum_value(policy_id)
    if policy == "LOW_PMM_SIGNED":
        upper_pct = min(snapshot.max_position_pct, snapshot.max_abs_position_pct)
        lower_pct = max(snapshot.min_position_pct, -snapshot.max_abs_position_pct)
        lower = lower_pct * snapshot.total_allocation_quote
        upper = upper_pct * snapshot.total_allocation_quote
    elif policy == "HIGH_GRID_LONG":
        lower, upper = ZERO, snapshot.grid_total_exposure_limit_quote
    elif policy == "HIGH_GRID_SHORT":
        lower, upper = -snapshot.grid_total_exposure_limit_quote, ZERO
    elif policy == "REDUCTION_ONLY":
        lower = upper = snapshot.actual_signed_position_quote
    else:
        raise CapacityError(f"unknown risk policy: {policy}")

    hard_cap = snapshot.max_strategy_exposure_quote
    return CapacityBounds(
        lower_quote=max(lower, -hard_cap),
        upper_quote=min(upper, hard_cap),
    )


def accumulation_capacity_base(
    policy_id: object,
    side: str,
    snapshot: CapacitySnapshot,
    reserved_buy_accumulation_base: Decimal = ZERO,
    reserved_sell_accumulation_base: Decimal = ZERO,
) -> Decimal:
    """Return capacity for one new accumulation under worst-case same-side fills.

    BUY and SELL are evaluated independently; opposite resting orders are never
    assumed to offset one another.
    """

    if min(reserved_buy_accumulation_base, reserved_sell_accumulation_base) < ZERO:
        raise CapacityError("reserved accumulation cannot be negative")
    if _enum_value(policy_id) == "REDUCTION_ONLY":
        return ZERO
    bounds = policy_bounds(policy_id, snapshot)
    actual = snapshot.actual_signed_position_quote
    price = snapshot.risk_valuation_price
    normalized_side = _enum_value(side).upper()
    if normalized_side == "BUY":
        projected = actual + reserved_buy_accumulation_base * price
        return max(ZERO, (bounds.upper_quote - projected) / price)
    if normalized_side == "SELL":
        projected = actual - reserved_sell_accumulation_base * price
        return max(ZERO, (projected - bounds.lower_quote) / price)
    raise CapacityError(f"unknown order side: {side}")
