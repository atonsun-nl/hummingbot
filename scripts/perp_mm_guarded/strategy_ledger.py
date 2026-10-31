"""Strategy-specific FIFO fills, fees, funding and equity ledger."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Dict, List, Optional, Set


ZERO = Decimal("0")


class LedgerError(RuntimeError):
    pass


class LedgerSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"

    @property
    def sign(self) -> Decimal:
        return Decimal("1") if self == LedgerSide.BUY else Decimal("-1")


@dataclass
class OpenLot:
    fill_id: str
    side: LedgerSide
    amount_base: Decimal
    entry_price: Decimal
    entry_fee_quote: Decimal
    funding_pnl_quote: Decimal = ZERO
    controller_id: Optional[str] = None
    executor_id: Optional[str] = None

    def __post_init__(self):
        if not all(value.is_finite() for value in (
            self.amount_base, self.entry_price, self.entry_fee_quote, self.funding_pnl_quote
        )):
            raise LedgerError("non-finite FIFO lot")
        if self.amount_base <= ZERO or self.entry_price <= ZERO or self.entry_fee_quote < ZERO:
            raise LedgerError("invalid FIFO lot amount, price or fee")

    def to_dict(self) -> dict:
        payload = asdict(self)
        payload["side"] = self.side.value
        for name in ("amount_base", "entry_price", "entry_fee_quote", "funding_pnl_quote"):
            payload[name] = str(payload[name])
        return payload

    @classmethod
    def from_dict(cls, payload: dict) -> "OpenLot":
        data = dict(payload)
        data["side"] = LedgerSide(data["side"])
        for name in ("amount_base", "entry_price", "entry_fee_quote", "funding_pnl_quote"):
            data[name] = Decimal(str(data.get(name, "0")))
        return cls(**data)


@dataclass(frozen=True)
class LedgerSnapshot:
    strategy_initial_equity_quote: Decimal
    realized_trading_pnl_quote: Decimal
    unrealized_trading_pnl_quote: Decimal
    trading_fees_quote: Decimal
    funding_pnl_quote: Decimal
    strategy_net_pnl_quote: Decimal
    strategy_equity_quote: Decimal
    strategy_equity_high_watermark: Decimal
    strategy_drawdown_pct: Decimal
    start_of_day_strategy_equity_quote: Decimal
    daily_strategy_net_pnl_quote: Decimal
    signed_position_base: Decimal


@dataclass
class StrategyLedger:
    strategy_initial_equity_quote: Decimal
    realized_trading_pnl_quote: Decimal = ZERO
    unrealized_trading_pnl_quote: Decimal = ZERO
    trading_fees_quote: Decimal = ZERO
    funding_pnl_quote: Decimal = ZERO
    strategy_equity_high_watermark: Decimal = ZERO
    start_of_day_strategy_equity_quote: Decimal = ZERO
    risk_day_started_at: Decimal = ZERO
    capital_reset_id: Optional[str] = None
    open_lots: List[OpenLot] = field(default_factory=list)
    processed_fill_ids: Set[str] = field(default_factory=set)
    processed_funding_ids: Set[str] = field(default_factory=set)
    _fill_ids_cache: List[str] = field(default_factory=list, init=False, repr=False)
    _funding_ids_cache: List[str] = field(default_factory=list, init=False, repr=False)
    external_cash_flows: Dict[str, Decimal] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.strategy_initial_equity_quote.is_finite() or self.strategy_initial_equity_quote <= ZERO:
            raise LedgerError("strategy_initial_equity_quote must be finite and positive")
        if self.strategy_equity_high_watermark <= ZERO:
            self.strategy_equity_high_watermark = self.strategy_initial_equity_quote
        if self.start_of_day_strategy_equity_quote <= ZERO:
            self.start_of_day_strategy_equity_quote = self.strategy_initial_equity_quote

    @property
    def signed_position_base(self) -> Decimal:
        return sum((lot.amount_base * lot.side.sign for lot in self.open_lots), ZERO)

    @property
    def cumulative_strategy_net_pnl_quote(self) -> Decimal:
        return (
            self.realized_trading_pnl_quote
            + self.unrealized_trading_pnl_quote
            - self.trading_fees_quote
            + self.funding_pnl_quote
        )

    @property
    def strategy_equity_quote(self) -> Decimal:
        return self.strategy_initial_equity_quote + self.cumulative_strategy_net_pnl_quote

    def record_fill(
        self,
        *,
        fill_id: str,
        side: LedgerSide,
        amount_base: Decimal,
        price: Decimal,
        fee_quote: Decimal,
        controller_id: Optional[str] = None,
        executor_id: Optional[str] = None,
    ) -> None:
        if fill_id in self.processed_fill_ids:
            return
        values = (amount_base, price, fee_quote)
        if not all(value.is_finite() for value in values):
            raise LedgerError("fill values must be finite")
        if amount_base <= ZERO or price <= ZERO or fee_quote < ZERO:
            raise LedgerError("fill amount/price must be positive and fee non-negative")

        original_amount = amount_base
        remaining = amount_base
        retained: List[OpenLot] = []
        for lot in self.open_lots:
            if remaining <= ZERO or lot.side == side:
                retained.append(lot)
                continue
            close_amount = min(remaining, lot.amount_base)
            self.realized_trading_pnl_quote += lot.side.sign * close_amount * (price - lot.entry_price)
            left = lot.amount_base - close_amount
            if left > ZERO:
                retained.append(
                    OpenLot(
                        fill_id=lot.fill_id,
                        side=lot.side,
                        amount_base=left,
                        entry_price=lot.entry_price,
                        entry_fee_quote=lot.entry_fee_quote * left / lot.amount_base,
                        funding_pnl_quote=lot.funding_pnl_quote * left / lot.amount_base,
                        controller_id=lot.controller_id,
                        executor_id=lot.executor_id,
                    )
                )
            remaining -= close_amount

        if remaining > ZERO:
            opening_fee = fee_quote * remaining / original_amount
            retained.append(
                OpenLot(
                    fill_id=fill_id,
                    side=side,
                    amount_base=remaining,
                    entry_price=price,
                    entry_fee_quote=opening_fee,
                    funding_pnl_quote=ZERO,
                    controller_id=controller_id,
                    executor_id=executor_id,
                )
            )
        self.open_lots = retained
        self.trading_fees_quote += fee_quote
        self.processed_fill_ids.add(fill_id)

    def adjust_fill_fee(self, fill_id: str, original_amount: Decimal, fee_quote: Decimal) -> None:
        """Apply an unresolved fill's fee; the caller removes its pending record atomically."""
        if fill_id not in self.processed_fill_ids or original_amount <= ZERO:
            raise LedgerError("fee adjustment requires a recorded fill and positive quantity")
        if not fee_quote.is_finite() or fee_quote < ZERO:
            raise LedgerError("converted fee must be finite and non-negative")
        self.trading_fees_quote += fee_quote
        for lot in self.open_lots:
            if lot.fill_id == fill_id:
                lot.entry_fee_quote += fee_quote * lot.amount_base / original_amount

    def record_funding(self, event_id: str, funding_pnl_quote: Decimal) -> None:
        if event_id in self.processed_funding_ids:
            return
        if not funding_pnl_quote.is_finite():
            raise LedgerError("funding PnL must be finite")
        total_open = sum((lot.amount_base for lot in self.open_lots), ZERO)
        if total_open > ZERO:
            for lot in self.open_lots:
                lot.funding_pnl_quote += funding_pnl_quote * lot.amount_base / total_open
        self.funding_pnl_quote += funding_pnl_quote
        self.processed_funding_ids.add(event_id)

    def record_external_cash_flow(self, event_id: str, amount_quote: Decimal) -> None:
        if event_id in self.external_cash_flows:
            return
        if not amount_quote.is_finite():
            raise LedgerError("external cash flow must be finite")
        self.external_cash_flows[event_id] = amount_quote

    def mark_to_market(self, price: Decimal) -> LedgerSnapshot:
        if not price.is_finite() or price <= ZERO:
            raise LedgerError("mark price must be finite and positive")
        self.unrealized_trading_pnl_quote = sum(
            (lot.side.sign * lot.amount_base * (price - lot.entry_price) for lot in self.open_lots),
            ZERO,
        )
        equity = self.strategy_equity_quote
        if not equity.is_finite() or equity <= ZERO:
            raise LedgerError("strategy equity is non-positive or non-finite")
        self.strategy_equity_high_watermark = max(self.strategy_equity_high_watermark, equity)
        denominator = self.strategy_equity_high_watermark
        drawdown = (denominator - equity) / denominator
        daily = equity - self.start_of_day_strategy_equity_quote
        return LedgerSnapshot(
            strategy_initial_equity_quote=self.strategy_initial_equity_quote,
            realized_trading_pnl_quote=self.realized_trading_pnl_quote,
            unrealized_trading_pnl_quote=self.unrealized_trading_pnl_quote,
            trading_fees_quote=self.trading_fees_quote,
            funding_pnl_quote=self.funding_pnl_quote,
            strategy_net_pnl_quote=self.cumulative_strategy_net_pnl_quote,
            strategy_equity_quote=equity,
            strategy_equity_high_watermark=denominator,
            strategy_drawdown_pct=drawdown,
            start_of_day_strategy_equity_quote=self.start_of_day_strategy_equity_quote,
            daily_strategy_net_pnl_quote=daily,
            signed_position_base=self.signed_position_base,
        )

    def start_risk_day(self, market_timestamp: Decimal) -> None:
        if not market_timestamp.is_finite() or market_timestamp < ZERO:
            raise LedgerError("risk day timestamp must be finite and non-negative")
        self.risk_day_started_at = market_timestamp
        self.start_of_day_strategy_equity_quote = self.strategy_equity_quote

    def capital_reset(
        self,
        *,
        reset_id: str,
        new_initial_equity_quote: Decimal,
        in_halt: bool,
        actual_position_base: Decimal,
        inherited_inventory_base: Decimal,
        has_orders: bool,
        has_pending_ambiguity: bool,
        reservation_count: int,
        inventory_epsilon: Decimal,
        reset_timestamp: Decimal,
    ) -> None:
        if not in_halt:
            raise LedgerError("capital reset is allowed only in HALT")
        if (
            abs(actual_position_base) > inventory_epsilon
            or abs(inherited_inventory_base) > inventory_epsilon
            or has_orders
            or has_pending_ambiguity
            or reservation_count != 0
            or self.open_lots
        ):
            raise LedgerError("capital reset requires a fully flat, reconciled and reservation-free state")
        if not new_initial_equity_quote.is_finite() or new_initial_equity_quote <= ZERO:
            raise LedgerError("new strategy capital must be finite and positive")
        self.strategy_initial_equity_quote = new_initial_equity_quote
        self.realized_trading_pnl_quote = ZERO
        self.unrealized_trading_pnl_quote = ZERO
        self.trading_fees_quote = ZERO
        self.funding_pnl_quote = ZERO
        self.strategy_equity_high_watermark = new_initial_equity_quote
        self.start_of_day_strategy_equity_quote = new_initial_equity_quote
        self.risk_day_started_at = reset_timestamp
        self.capital_reset_id = reset_id

    def to_dict(self) -> dict:
        decimal_fields = (
            "strategy_initial_equity_quote",
            "realized_trading_pnl_quote",
            "unrealized_trading_pnl_quote",
            "trading_fees_quote",
            "funding_pnl_quote",
            "strategy_equity_high_watermark",
            "start_of_day_strategy_equity_quote",
            "risk_day_started_at",
        )
        result = {name: str(getattr(self, name)) for name in decimal_fields}
        # Histories only grow; replace cached lists on events, never mutate an enqueued snapshot.
        if len(self._fill_ids_cache) != len(self.processed_fill_ids):
            self._fill_ids_cache = sorted(self.processed_fill_ids)
        if len(self._funding_ids_cache) != len(self.processed_funding_ids):
            self._funding_ids_cache = sorted(self.processed_funding_ids)
        result.update(
            {
                "capital_reset_id": self.capital_reset_id,
                "open_lots": [lot.to_dict() for lot in self.open_lots],
                "processed_fill_ids": self._fill_ids_cache,
                "processed_funding_ids": self._funding_ids_cache,
                "external_cash_flows": {key: str(value) for key, value in self.external_cash_flows.items()},
            }
        )
        return result

    @classmethod
    def from_dict(cls, payload: dict) -> "StrategyLedger":
        decimal_fields = (
            "strategy_initial_equity_quote",
            "realized_trading_pnl_quote",
            "unrealized_trading_pnl_quote",
            "trading_fees_quote",
            "funding_pnl_quote",
            "strategy_equity_high_watermark",
            "start_of_day_strategy_equity_quote",
            "risk_day_started_at",
        )
        kwargs = {name: Decimal(str(payload.get(name, "0"))) for name in decimal_fields}
        if not all(value.is_finite() for value in kwargs.values()):
            raise LedgerError("non-finite financial checkpoint")
        kwargs.update(
            {
                "capital_reset_id": payload.get("capital_reset_id"),
                "open_lots": [OpenLot.from_dict(item) for item in payload.get("open_lots", [])],
                "processed_fill_ids": set(payload.get("processed_fill_ids", [])),
                "processed_funding_ids": set(payload.get("processed_funding_ids", [])),
                "external_cash_flows": {
                    key: Decimal(str(value)) for key, value in payload.get("external_cash_flows", {}).items()
                },
            }
        )
        return cls(**kwargs)
