"""Ownership and reduction logic for inventory inherited across controller changes."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, localcontext
from enum import Enum
from typing import Iterable, List, Optional


ZERO = Decimal("0")


class InventoryError(RuntimeError):
    pass


class InventorySide(str, Enum):
    LONG = "LONG"
    SHORT = "SHORT"

    @property
    def sign(self) -> Decimal:
        return Decimal("1") if self == InventorySide.LONG else Decimal("-1")


class InventoryStatus(str, Enum):
    NONE = "NONE"
    OWNED = "OWNED"
    COST_BASIS_UNKNOWN = "COST_BASIS_UNKNOWN"


@dataclass
class InventoryLot:
    lot_id: str
    side: InventorySide
    amount_base: Decimal
    cost_basis: Decimal
    entry_fees_quote: Decimal = ZERO
    funding_pnl_quote: Decimal = ZERO
    controller_id: Optional[str] = None
    executor_id: Optional[str] = None
    fill_id: Optional[str] = None

    def __post_init__(self) -> None:
        values = (self.amount_base, self.cost_basis, self.entry_fees_quote, self.funding_pnl_quote)
        if not all(value.is_finite() for value in values):
            raise InventoryError("inventory lot values must be finite")
        if self.amount_base <= ZERO or self.cost_basis <= ZERO or self.entry_fees_quote < ZERO:
            raise InventoryError("inventory amount/cost must be positive and entry fees non-negative")

    def to_dict(self) -> dict:
        payload = asdict(self)
        payload["side"] = self.side.value
        for key in ("amount_base", "cost_basis", "entry_fees_quote", "funding_pnl_quote"):
            payload[key] = str(payload[key])
        return payload

    @classmethod
    def from_dict(cls, payload: dict) -> "InventoryLot":
        data = dict(payload)
        data["side"] = InventorySide(data["side"])
        for key in ("amount_base", "cost_basis", "entry_fees_quote", "funding_pnl_quote"):
            data[key] = Decimal(str(data[key]))
        return cls(**data)


@dataclass(frozen=True)
class ReductionResult:
    reduced_base: Decimal
    remaining_base: Decimal
    allocated_entry_fees_quote: Decimal
    allocated_funding_pnl_quote: Decimal
    raw_cost_quote: Decimal
    origin_lot_ids: List[str]


@dataclass
class InventoryGuard:
    lots: List[InventoryLot] = field(default_factory=list)
    status: InventoryStatus = InventoryStatus.NONE

    @property
    def side(self) -> Optional[InventorySide]:
        return self.lots[0].side if self.lots else None

    @property
    def amount_base(self) -> Decimal:
        return sum((lot.amount_base for lot in self.lots), ZERO)

    @property
    def entry_fees_quote(self) -> Decimal:
        return sum((lot.entry_fees_quote for lot in self.lots), ZERO)

    @property
    def funding_pnl_quote(self) -> Decimal:
        return sum((lot.funding_pnl_quote for lot in self.lots), ZERO)

    @property
    def cost_basis(self) -> Optional[Decimal]:
        quantity = self.amount_base
        if quantity <= ZERO:
            return None
        return sum((lot.amount_base * lot.cost_basis for lot in self.lots), ZERO) / quantity

    @property
    def signed_amount_base(self) -> Decimal:
        return self.amount_base * self.side.sign if self.side is not None else ZERO

    def adopt(self, lots: Iterable[InventoryLot], actual_signed_position_base: Decimal, epsilon: Decimal) -> None:
        candidate = list(lots)
        if not actual_signed_position_base.is_finite() or epsilon <= ZERO:
            raise InventoryError("actual position must be finite and epsilon positive")
        if not candidate:
            if abs(actual_signed_position_base) <= epsilon:
                self.clear()
                return
            self.lots = []
            self.status = InventoryStatus.COST_BASIS_UNKNOWN
            return
        sides = {lot.side for lot in candidate}
        if len(sides) != 1:
            raise InventoryError("inherited lots must have one net side")
        side = next(iter(sides))
        candidate_signed = sum((lot.amount_base for lot in candidate), ZERO) * side.sign
        if abs(candidate_signed - actual_signed_position_base) > epsilon:
            raise InventoryError("fill ledger does not reconcile with actual position")
        self.lots = candidate
        self.status = InventoryStatus.OWNED

    def clear(self) -> None:
        self.lots = []
        self.status = InventoryStatus.NONE

    def trade_breakeven(self, expected_exit_fee_rate: Decimal) -> Optional[Decimal]:
        return self._breakeven(expected_exit_fee_rate, include_funding=False)

    def economic_breakeven(
        self, expected_exit_fee_rate: Decimal, requested_base: Optional[Decimal] = None
    ) -> Optional[Decimal]:
        if requested_base is not None:
            if not requested_base.is_finite() or requested_base < ZERO:
                raise InventoryError("requested FIFO quantity must be finite and non-negative")
            remaining = min(requested_base, self.amount_base)
            selected = []
            for lot in self.lots:
                take = min(remaining, lot.amount_base)
                if take <= ZERO:
                    break
                fraction = take / lot.amount_base
                selected.append(InventoryLot(
                    lot_id=lot.lot_id, side=lot.side, amount_base=take, cost_basis=lot.cost_basis,
                    entry_fees_quote=lot.entry_fees_quote * fraction,
                    funding_pnl_quote=lot.funding_pnl_quote * fraction,
                ))
                remaining -= take
            return InventoryGuard(lots=selected, status=self.status)._breakeven(expected_exit_fee_rate, True)
        return self._breakeven(expected_exit_fee_rate, include_funding=True)

    def _breakeven(self, expected_exit_fee_rate: Decimal, include_funding: bool) -> Optional[Decimal]:
        if self.status == InventoryStatus.COST_BASIS_UNKNOWN:
            return None
        quantity = self.amount_base
        basis = self.cost_basis
        side = self.side
        if quantity <= ZERO or basis is None or side is None:
            return None
        if not expected_exit_fee_rate.is_finite() or expected_exit_fee_rate < ZERO:
            raise InventoryError("exit fee rate must be finite and non-negative")
        entry_fees = self.entry_fees_quote
        funding = self.funding_pnl_quote if include_funding else ZERO
        if side == InventorySide.LONG:
            denominator = quantity * (Decimal("1") - expected_exit_fee_rate)
            numerator = quantity * basis + entry_fees - funding
        else:
            denominator = quantity * (Decimal("1") + expected_exit_fee_rate)
            numerator = quantity * basis - entry_fees + funding
        if denominator <= ZERO:
            raise InventoryError("invalid breakeven denominator")
        with localcontext() as ctx:
            ctx.rounding = ROUND_CEILING if side == InventorySide.LONG else ROUND_FLOOR
            return numerator / denominator

    def expected_reduction_pnl(
        self,
        requested_base: Decimal,
        execution_price: Decimal,
        expected_exit_fee_rate: Decimal,
    ) -> Decimal:
        if self.status != InventoryStatus.OWNED or self.side is None:
            raise InventoryError("known owned inventory is required for profit-based reduction")
        quantity = min(requested_base, self.amount_base)
        if quantity <= ZERO or execution_price <= ZERO:
            return ZERO
        remaining = quantity
        pnl = ZERO
        for lot in self.lots:
            if remaining <= ZERO:
                break
            take = min(remaining, lot.amount_base)
            fraction = take / lot.amount_base
            allocated_entry_fee = lot.entry_fees_quote * fraction
            allocated_funding = lot.funding_pnl_quote * fraction
            exit_fee = take * execution_price * expected_exit_fee_rate
            pnl += (
                self.side.sign * take * (execution_price - lot.cost_basis)
                - allocated_entry_fee
                - exit_fee
                + allocated_funding
            )
            remaining -= take
        return pnl

    def profitable_reduction(
        self,
        requested_base: Decimal,
        execution_price: Decimal,
        expected_exit_fee_rate: Decimal,
        min_exit_edge: Decimal,
    ) -> bool:
        quantity = min(requested_base, self.amount_base)
        expected = self.expected_reduction_pnl(quantity, execution_price, expected_exit_fee_rate)
        return expected >= quantity * execution_price * min_exit_edge

    def reduce_fifo(self, requested_base: Decimal) -> ReductionResult:
        if requested_base < ZERO or not requested_base.is_finite():
            raise InventoryError("reduction amount must be finite and non-negative")
        remaining_request = min(requested_base, self.amount_base)
        reduced = remaining_request
        fees = funding = cost = ZERO
        origins: List[str] = []
        retained: List[InventoryLot] = []
        for lot in self.lots:
            if remaining_request <= ZERO:
                retained.append(lot)
                continue
            take = min(remaining_request, lot.amount_base)
            fraction = take / lot.amount_base
            fees += lot.entry_fees_quote * fraction
            funding += lot.funding_pnl_quote * fraction
            cost += lot.cost_basis * take
            origins.append(lot.lot_id)
            left = lot.amount_base - take
            if left > ZERO:
                retained.append(
                    InventoryLot(
                        lot_id=lot.lot_id,
                        side=lot.side,
                        amount_base=left,
                        cost_basis=lot.cost_basis,
                        entry_fees_quote=lot.entry_fees_quote * (Decimal("1") - fraction),
                        funding_pnl_quote=lot.funding_pnl_quote * (Decimal("1") - fraction),
                        controller_id=lot.controller_id,
                        executor_id=lot.executor_id,
                        fill_id=lot.fill_id,
                    )
                )
            remaining_request -= take
        self.lots = retained
        if not self.lots:
            self.status = InventoryStatus.NONE
        return ReductionResult(reduced, self.amount_base, fees, funding, cost, origins)

    def is_compatible(self, direction: str, epsilon: Decimal = Decimal("1e-12")) -> bool:
        if self.amount_base <= epsilon:
            return True
        normalized = str(getattr(direction, "value", direction)).upper()
        return (normalized == "LONG" and self.side == InventorySide.LONG) or (
            normalized == "SHORT" and self.side == InventorySide.SHORT
        )

    def to_dict(self) -> dict:
        return {"status": self.status.value, "lots": [lot.to_dict() for lot in self.lots]}

    @classmethod
    def from_dict(cls, payload: dict) -> "InventoryGuard":
        return cls(
            lots=[InventoryLot.from_dict(item) for item in payload.get("lots", [])],
            status=InventoryStatus(payload.get("status", "NONE")),
        )

