"""Atomic, connector-neutral zero-crossing and capacity reservation guard.

Every order path calls :meth:`NetPositionGuard.reserve` immediately before the
connector placement API.  A reservation remains effective through a pending
cancel and is released only by a terminal event.  This is the common boundary
used by controller, executor and supervisor generated orders.
"""

from __future__ import annotations

import threading
import uuid
from dataclasses import asdict, dataclass, field
from decimal import Decimal, ROUND_DOWN
from enum import Enum
from typing import Callable, Dict, Iterable, List, Optional, Set

from .capacity_policy import CapacitySnapshot, accumulation_capacity_base


ZERO = Decimal("0")


class GuardError(RuntimeError):
    pass


class OrderSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderIntent(str, Enum):
    REDUCTION = "REDUCTION"
    ACCUMULATION = "ACCUMULATION"


class ReservationState(str, Enum):
    PROVISIONAL = "PROVISIONAL"
    OPEN = "OPEN"
    CANCEL_PENDING = "CANCEL_PENDING"
    TERMINAL = "TERMINAL"


@dataclass(frozen=True)
class GuardContext:
    market_key: str
    execution_state: str
    risk_policy_id: str
    capacity_domain: str
    actual_signed_position_base: Decimal
    risk_valuation_price: Decimal
    total_allocation_quote: Decimal
    min_position_pct: Decimal
    max_position_pct: Decimal
    max_abs_position_pct: Decimal
    grid_total_exposure_limit_quote: Decimal
    max_strategy_exposure_quote: Decimal
    grid_loss_capacity_quote: Decimal = Decimal("Infinity")
    inventory_epsilon: Decimal = Decimal("1e-12")

    def capacity_snapshot(self) -> CapacitySnapshot:
        return CapacitySnapshot(
            actual_signed_position_base=self.actual_signed_position_base,
            risk_valuation_price=self.risk_valuation_price,
            total_allocation_quote=self.total_allocation_quote,
            min_position_pct=self.min_position_pct,
            max_position_pct=self.max_position_pct,
            max_abs_position_pct=self.max_abs_position_pct,
            grid_total_exposure_limit_quote=self.grid_total_exposure_limit_quote,
            max_strategy_exposure_quote=self.max_strategy_exposure_quote,
        )


@dataclass
class OrderReservation:
    reservation_id: str
    market_key: str
    capacity_domain: str
    execution_state_at_reservation: str
    risk_policy_id: str
    side: OrderSide
    intent: OrderIntent
    remaining_base: Decimal
    reserved_quote: Decimal
    order_price: Decimal
    risk_valuation_price: Decimal
    reserved_loss_to_stop_quote: Decimal
    stop_exit_price: Decimal
    expected_open_fee_rate: Decimal
    expected_close_fee_rate: Decimal
    position_sign_at_reservation: int
    controller_id: Optional[str] = None
    executor_id: Optional[str] = None
    parent_grid_cycle_id: Optional[str] = None
    native_oco_group_id: Optional[str] = None
    client_order_id: Optional[str] = None
    exchange_order_id: Optional[str] = None
    lifecycle_state: ReservationState = ReservationState.PROVISIONAL
    revision: int = 1
    created_at: Decimal = ZERO
    updated_at: Decimal = ZERO
    processed_event_ids: Set[str] = field(default_factory=set, repr=False)

    def to_dict(self) -> dict:
        payload = asdict(self)
        for key, value in list(payload.items()):
            if isinstance(value, Decimal):
                payload[key] = str(value)
            elif isinstance(value, Enum):
                payload[key] = value.value
            elif isinstance(value, set):
                payload[key] = sorted(value)
        return payload

    @classmethod
    def from_dict(cls, payload: dict) -> "OrderReservation":
        data = dict(payload)
        for key in (
            "remaining_base",
            "reserved_quote",
            "order_price",
            "risk_valuation_price",
            "reserved_loss_to_stop_quote",
            "stop_exit_price",
            "expected_open_fee_rate",
            "expected_close_fee_rate",
            "created_at",
            "updated_at",
        ):
            data[key] = Decimal(str(data.get(key, "0")))
        if data["created_at"] == ZERO:
            data["created_at"] = data["updated_at"]
        if data["risk_valuation_price"] <= ZERO and data["remaining_base"] > ZERO:
            data["risk_valuation_price"] = data["reserved_quote"] / data["remaining_base"]
        if data["order_price"] <= ZERO:
            data["order_price"] = data["risk_valuation_price"]
        data["side"] = OrderSide(data["side"])
        data["intent"] = OrderIntent(data["intent"])
        data["lifecycle_state"] = ReservationState(data["lifecycle_state"])
        data["processed_event_ids"] = set(data.get("processed_event_ids", []))
        for key in (
            "remaining_base", "reserved_quote", "order_price", "risk_valuation_price",
            "reserved_loss_to_stop_quote", "stop_exit_price", "expected_open_fee_rate", "expected_close_fee_rate",
        ):
            if not data[key].is_finite() or data[key] < ZERO:
                raise GuardError(f"invalid checkpoint reservation: {key}")
        return cls(**data)


@dataclass(frozen=True)
class GuardDecision:
    allowed: bool
    final_amount_base: Decimal
    intent: OrderIntent
    reason_code: str
    reservation: Optional[OrderReservation] = None


def quantize_down(value: Decimal, increment: Decimal) -> Decimal:
    if not value.is_finite() or not increment.is_finite() or increment <= ZERO:
        raise GuardError("value and increment must be finite; increment must be positive")
    if value <= ZERO:
        return ZERO
    return (value / increment).to_integral_value(rounding=ROUND_DOWN) * increment


def classify_intent(side: OrderSide, actual_signed_position_base: Decimal, epsilon: Decimal) -> OrderIntent:
    if side == OrderSide.SELL and actual_signed_position_base > epsilon:
        return OrderIntent.REDUCTION
    if side == OrderSide.BUY and actual_signed_position_base < -epsilon:
        return OrderIntent.REDUCTION
    return OrderIntent.ACCUMULATION


class NetPositionGuard:
    """Serializes reconcile/capacity/reserve decisions for a market key."""

    def __init__(self, persist: Optional[Callable[[List[dict]], None]] = None):
        self._lock = threading.RLock()
        self._reservations: Dict[str, OrderReservation] = {}
        self._persist = persist

    @property
    def active_reservations(self) -> List[OrderReservation]:
        with self._lock:
            return [r for r in self._reservations.values() if r.lifecycle_state != ReservationState.TERMINAL]

    def _save(self) -> None:
        if self._persist is not None:
            self._persist([reservation.to_dict() for reservation in self.active_reservations])

    def _for_market(self, market_key: str) -> Iterable[OrderReservation]:
        return (
            reservation
            for reservation in self._reservations.values()
            if reservation.market_key == market_key and reservation.lifecycle_state != ReservationState.TERMINAL
        )

    def available_reduction_base(
        self,
        *,
        market_key: str,
        side: OrderSide,
        actual_signed_position_base: Decimal,
        inventory_epsilon: Decimal = Decimal("1e-12"),
    ) -> Decimal:
        """Return unreserved reduction capacity without permitting a reversal."""

        with self._lock:
            if not actual_signed_position_base.is_finite() or inventory_epsilon < ZERO:
                raise GuardError("position and epsilon must be finite; epsilon cannot be negative")
            if classify_intent(side, actual_signed_position_base, inventory_epsilon) != OrderIntent.REDUCTION:
                return ZERO
            already_reserved = sum(
                (
                    reservation.remaining_base
                    for reservation in self._for_market(market_key)
                    if reservation.side == side
                ),
                ZERO,
            )
            return max(ZERO, abs(actual_signed_position_base) - already_reserved)

    def submission_capacity(self, context: GuardContext, side: OrderSide, exclude_id: Optional[str] = None) -> Decimal:
        """Recheck a durable provisional order without counting itself twice."""
        with self._lock:
            others = [r for r in self._for_market(context.market_key) if r.reservation_id != exclude_id]
            if classify_intent(side, context.actual_signed_position_base, context.inventory_epsilon) == OrderIntent.REDUCTION:
                return max(ZERO, abs(context.actual_signed_position_base) - sum(
                    (r.remaining_base for r in others if r.side == side), ZERO
                ))
            if context.risk_policy_id == "REDUCTION_ONLY":
                return ZERO
            return accumulation_capacity_base(
                context.risk_policy_id, side.value, context.capacity_snapshot(),
                sum((r.remaining_base for r in others if r.side == OrderSide.BUY), ZERO),
                sum((r.remaining_base for r in others if r.side == OrderSide.SELL), ZERO),
            )

    def reserve(
        self,
        *,
        context: GuardContext,
        side: OrderSide,
        requested_base: Decimal,
        amount_increment: Decimal,
        minimum_amount_base: Decimal = ZERO,
        minimum_notional_quote: Decimal = ZERO,
        reserved_loss_to_stop_quote: Decimal = ZERO,
        order_price: Optional[Decimal] = None,
        stop_exit_price: Decimal = ZERO,
        expected_open_fee_rate: Decimal = ZERO,
        expected_close_fee_rate: Decimal = ZERO,
        remaining_grid_loss_capacity_quote: Optional[Decimal] = None,
        controller_id: Optional[str] = None,
        executor_id: Optional[str] = None,
        parent_grid_cycle_id: Optional[str] = None,
        now: Decimal = ZERO,
    ) -> GuardDecision:
        with self._lock:
            numeric = (
                requested_base,
                amount_increment,
                minimum_amount_base,
                minimum_notional_quote,
                reserved_loss_to_stop_quote,
                stop_exit_price,
                expected_open_fee_rate,
                expected_close_fee_rate,
            )
            if not all(value.is_finite() for value in numeric):
                raise GuardError("order and reservation inputs must be finite")
            if requested_base <= ZERO:
                return GuardDecision(False, ZERO, OrderIntent.ACCUMULATION, "NON_POSITIVE_AMOUNT")
            effective_order_price = context.risk_valuation_price if order_price is None else order_price
            if not effective_order_price.is_finite() or effective_order_price <= ZERO:
                raise GuardError("order price must be finite and positive")
            intent = classify_intent(side, context.actual_signed_position_base, context.inventory_epsilon)
            market_reservations = list(self._for_market(context.market_key))

            if intent == OrderIntent.REDUCTION:
                already_reserved = sum(
                    (
                        reservation.remaining_base
                        for reservation in market_reservations
                        if reservation.side == side
                    ),
                    ZERO,
                )
                available = max(ZERO, abs(context.actual_signed_position_base) - already_reserved)
            else:
                if context.risk_policy_id == "REDUCTION_ONLY":
                    return GuardDecision(False, ZERO, intent, "ACCUMULATION_DISABLED")
                reserved_buy = sum(
                    (r.remaining_base for r in market_reservations if r.side == OrderSide.BUY),
                    ZERO,
                )
                reserved_sell = sum(
                    (r.remaining_base for r in market_reservations if r.side == OrderSide.SELL),
                    ZERO,
                )
                available = accumulation_capacity_base(
                    context.risk_policy_id,
                    side.value,
                    context.capacity_snapshot(),
                    reserved_buy,
                    reserved_sell,
                )

            final_amount = quantize_down(min(requested_base, available), amount_increment)
            if final_amount < minimum_amount_base or final_amount * context.risk_valuation_price < minimum_notional_quote:
                return GuardDecision(False, ZERO, intent, "BELOW_EXCHANGE_MINIMUM")

            if intent == OrderIntent.ACCUMULATION and reserved_loss_to_stop_quote > ZERO:
                if remaining_grid_loss_capacity_quote is None or remaining_grid_loss_capacity_quote < ZERO:
                    return GuardDecision(False, ZERO, intent, "GRID_LOSS_CAPACITY_UNAVAILABLE")
                proportional_loss = reserved_loss_to_stop_quote * final_amount / requested_base
                if proportional_loss > remaining_grid_loss_capacity_quote:
                    loss_scale = remaining_grid_loss_capacity_quote / proportional_loss
                    final_amount = quantize_down(final_amount * loss_scale, amount_increment)
                    proportional_loss = reserved_loss_to_stop_quote * final_amount / requested_base
                    if (
                        final_amount < minimum_amount_base
                        or final_amount * context.risk_valuation_price < minimum_notional_quote
                    ):
                        return GuardDecision(False, ZERO, intent, "INSUFFICIENT_RISK_BUDGET")
                reserved_loss_to_stop_quote = proportional_loss
            elif intent == OrderIntent.REDUCTION:
                reserved_loss_to_stop_quote = ZERO

            reservation = OrderReservation(
                reservation_id=str(uuid.uuid4()),
                market_key=context.market_key,
                capacity_domain=context.capacity_domain,
                execution_state_at_reservation=context.execution_state,
                risk_policy_id=context.risk_policy_id,
                side=side,
                intent=intent,
                remaining_base=final_amount,
                reserved_quote=final_amount * context.risk_valuation_price,
                order_price=effective_order_price,
                risk_valuation_price=context.risk_valuation_price,
                reserved_loss_to_stop_quote=reserved_loss_to_stop_quote,
                stop_exit_price=stop_exit_price,
                expected_open_fee_rate=expected_open_fee_rate,
                expected_close_fee_rate=expected_close_fee_rate,
                position_sign_at_reservation=(context.actual_signed_position_base > ZERO)
                - (context.actual_signed_position_base < ZERO),
                controller_id=controller_id,
                executor_id=executor_id,
                parent_grid_cycle_id=parent_grid_cycle_id,
                created_at=now,
                updated_at=now,
            )
            self._reservations[reservation.reservation_id] = reservation
            # Durable callback happens while the market transaction is locked and
            # before the caller can invoke connector placement.
            self._save()
            reason = "REDUCTION_CAPPED" if final_amount < requested_base and intent == OrderIntent.REDUCTION else "RESERVED"
            return GuardDecision(True, final_amount, intent, reason, reservation)

    def revalue_market(
        self,
        market_key: str,
        risk_valuation_price: Decimal,
        now: Decimal = ZERO,
        expected_open_fee_rate: Optional[Decimal] = None,
        expected_close_fee_rate: Optional[Decimal] = None,
    ) -> None:
        """Revalue every active reservation without releasing any capacity."""

        if not risk_valuation_price.is_finite() or risk_valuation_price <= ZERO:
            raise GuardError("risk valuation price must be finite and positive")
        with self._lock:
            changed = False
            for reservation in self._for_market(market_key):
                if expected_open_fee_rate is not None:
                    reservation.expected_open_fee_rate = expected_open_fee_rate
                if expected_close_fee_rate is not None:
                    reservation.expected_close_fee_rate = expected_close_fee_rate
                new_reserved_loss = reservation.reserved_loss_to_stop_quote
                if reservation.intent == OrderIntent.ACCUMULATION and reservation.stop_exit_price > ZERO:
                    gross_per_base = (
                        max(reservation.order_price - reservation.stop_exit_price, ZERO)
                        if reservation.side == OrderSide.BUY
                        else max(reservation.stop_exit_price - reservation.order_price, ZERO)
                    )
                    new_reserved_loss = reservation.remaining_base * (
                        gross_per_base
                        + reservation.order_price * reservation.expected_open_fee_rate
                        + reservation.stop_exit_price * reservation.expected_close_fee_rate
                    )
                if (
                    reservation.risk_valuation_price != risk_valuation_price
                    or reservation.reserved_loss_to_stop_quote != new_reserved_loss
                ):
                    reservation.risk_valuation_price = risk_valuation_price
                    reservation.reserved_quote = reservation.remaining_base * risk_valuation_price
                    reservation.reserved_loss_to_stop_quote = new_reserved_loss
                    reservation.revision += 1
                    reservation.updated_at = now
                    changed = True
            if changed:
                self._save()

    def invalidate_unsafe(self, context: GuardContext, now: Decimal = ZERO) -> List[OrderReservation]:
        """Every still-executable order occupies capacity, including pending cancels."""
        with self._lock:
            reservations = sorted(self._for_market(context.market_key), key=lambda r: (r.created_at, r.reservation_id))
            kept_buy = kept_sell = kept_grid_loss = ZERO
            invalid = []
            for reservation in reservations:
                current = classify_intent(reservation.side, context.actual_signed_position_base, context.inventory_epsilon)
                if current == OrderIntent.REDUCTION:
                    used = kept_buy if reservation.side == OrderSide.BUY else kept_sell
                    available = max(ZERO, abs(context.actual_signed_position_base) - used)
                else:
                    available = accumulation_capacity_base(
                        context.risk_policy_id, reservation.side.value, context.capacity_snapshot(),
                        kept_buy, kept_sell,
                    )
                unsafe = current != reservation.intent or reservation.remaining_base > available + context.inventory_epsilon
                if current == OrderIntent.ACCUMULATION and reservation.stop_exit_price > ZERO:
                    unsafe = unsafe or kept_grid_loss + reservation.reserved_loss_to_stop_quote > context.grid_loss_capacity_quote
                    kept_grid_loss += reservation.reserved_loss_to_stop_quote
                if unsafe and reservation.lifecycle_state != ReservationState.CANCEL_PENDING:
                    reservation.lifecycle_state = ReservationState.CANCEL_PENDING
                    reservation.revision += 1
                    reservation.updated_at = now
                    invalid.append(reservation)
                if reservation.side == OrderSide.BUY:
                    kept_buy += reservation.remaining_base
                else:
                    kept_sell += reservation.remaining_base
            if invalid:
                self._save()
            return invalid

    def bind_order(
        self,
        reservation_id: str,
        client_order_id: str,
        exchange_order_id: Optional[str] = None,
        now: Decimal = ZERO,
    ) -> None:
        with self._lock:
            reservation = self._require(reservation_id)
            reservation.client_order_id = client_order_id
            reservation.exchange_order_id = exchange_order_id
            reservation.lifecycle_state = ReservationState.OPEN
            self._bump(reservation, now)

    def set_attribution(
        self,
        reservation_id: str,
        controller_id: Optional[str],
        executor_id: Optional[str],
        now: Decimal = ZERO,
    ) -> None:
        """Attach the orchestrator owner once its tracked order is visible."""

        with self._lock:
            reservation = self._require(reservation_id)
            if (
                reservation.controller_id == controller_id
                and reservation.executor_id == executor_id
            ):
                return
            reservation.controller_id = controller_id
            reservation.executor_id = executor_id
            self._bump(reservation, now)

    def reject(self, reservation_id: str, event_id: str, now: Decimal = ZERO) -> None:
        self.mark_terminal(reservation_id, event_id, now)

    def request_cancel(self, reservation_id: str, now: Decimal = ZERO) -> None:
        with self._lock:
            reservation = self._require(reservation_id)
            if reservation.lifecycle_state != ReservationState.TERMINAL:
                reservation.lifecycle_state = ReservationState.CANCEL_PENDING
                self._bump(reservation, now)

    def apply_fill(
        self,
        reservation_id: str,
        event_id: str,
        filled_base: Decimal,
        now: Decimal = ZERO,
    ) -> None:
        with self._lock:
            reservation = self._require(reservation_id)
            if event_id in reservation.processed_event_ids:
                return
            if filled_base < ZERO or not filled_base.is_finite():
                raise GuardError("filled amount must be finite and non-negative")
            old_remaining = reservation.remaining_base
            new_remaining = max(ZERO, old_remaining - filled_base)
            ratio = new_remaining / old_remaining if old_remaining > ZERO else ZERO
            reservation.remaining_base = new_remaining
            reservation.reserved_quote *= ratio
            reservation.reserved_loss_to_stop_quote *= ratio
            reservation.processed_event_ids.add(event_id)
            if new_remaining == ZERO:
                reservation.lifecycle_state = ReservationState.TERMINAL
            self._bump(reservation, now)

    def mark_terminal(self, reservation_id: str, event_id: str, now: Decimal = ZERO) -> None:
        with self._lock:
            reservation = self._require(reservation_id)
            if event_id in reservation.processed_event_ids:
                return
            reservation.processed_event_ids.add(event_id)
            reservation.remaining_base = ZERO
            reservation.reserved_quote = ZERO
            reservation.reserved_loss_to_stop_quote = ZERO
            reservation.lifecycle_state = ReservationState.TERMINAL
            self._bump(reservation, now)

    def reservations_for_order(self, order_id: str) -> List[OrderReservation]:
        with self._lock:
            return [
                reservation
                for reservation in self._reservations.values()
                if order_id in (reservation.client_order_id, reservation.exchange_order_id)
            ]

    def export_state(self) -> List[dict]:
        with self._lock:
            return [reservation.to_dict() for reservation in self._reservations.values()]

    def import_state(self, payload: Iterable[dict]) -> None:
        with self._lock:
            reservations = [OrderReservation.from_dict(item) for item in payload]
            self._reservations = {reservation.reservation_id: reservation for reservation in reservations}

    def _require(self, reservation_id: str) -> OrderReservation:
        try:
            return self._reservations[reservation_id]
        except KeyError as exc:
            raise GuardError(f"unknown reservation: {reservation_id}") from exc

    def _bump(self, reservation: OrderReservation, now: Decimal) -> None:
        reservation.revision += 1
        reservation.updated_at = now
        self._save()
