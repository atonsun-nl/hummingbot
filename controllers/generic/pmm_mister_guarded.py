"""Guarded signed-net perpetual market-making controller (PMMisterGuarded).

Combines PMM Mister's executor lifecycle (cooldown, effectivization, refresh)
with:
1. Symmetric signed-net inventory bands around neutral_position_pct (0.0)
   shifted dynamically by trend_score;
2. Breakeven exit clamping (position_profit_protection + clamp_to_breakeven)
   injected from the supervisor's FIFO InventoryGuard;
3. Side-specific markout spread and size multipliers (1/5/15/30s toxicity);
4. Zero-crossing capacity clamping so reduction orders never flip the position.
"""

from decimal import Decimal
from typing import List, Optional, Tuple

from pydantic import Field, model_validator

from controllers.generic.pmm_mister import PMMister as _PMMister
from controllers.generic.pmm_mister import PMMisterConfig as _PMMisterConfig
from hummingbot.core.data_type.common import PositionMode, PriceType, TradeType
from hummingbot.strategy_v2.models.executor_actions import CreateExecutorAction, ExecutorAction, StopExecutorAction
from scripts.perp_mm_guarded.inventory_guard import InventoryGuard, InventoryLot, InventoryStatus


ZERO = Decimal("0")
ONE = Decimal("1")
SUPPORTED_PERPETUAL_CONNECTORS = {
    "binance_perpetual",
    "binance_perpetual_testnet",
    "bitfinex_perpetual",
    "bitfinex_perpetual_testnet",
    "bybit_perpetual",
    "bybit_perpetual_testnet",
    "okx_perpetual",
    "hyperliquid_perpetual",
    "gate_io_perpetual",
    "kucoin_perpetual",
}


def _is_supported_perpetual_connector(connector_name: str) -> bool:
    name = (connector_name or "").strip().lower()
    return (
        name in SUPPORTED_PERPETUAL_CONNECTORS
        or name.endswith("_perpetual")
        or name.endswith("_perpetual_testnet")
    )


class PMMisterGuardedConfig(_PMMisterConfig):
    controller_name: str = "pmm_mister_guarded"
    connector_name: str = "binance_perpetual"
    portfolio_allocation: Decimal = Field(default=ONE, exclude=True)
    inventory_mode: str = "SIGNED_NET"
    neutral_position_pct: Decimal = Field(default=ZERO, json_schema_extra={"is_updatable": True})
    max_inventory_shift: Decimal = Field(default=Decimal("0.15"), json_schema_extra={"is_updatable": True})
    inventory_band_width: Decimal = Field(default=Decimal("0.20"), json_schema_extra={"is_updatable": True})
    max_abs_position_pct: Decimal = Field(default=Decimal("0.35"), json_schema_extra={"is_updatable": True})
    min_skew: Decimal = Field(default=Decimal("0.10"), json_schema_extra={"is_updatable": True})
    trend_score: Decimal = Field(default=ZERO, ge=-1, le=1, json_schema_extra={"is_updatable": True})
    markout_buy_spread_multiplier: Decimal = Field(default=ONE, ge=1, le=2, json_schema_extra={"is_updatable": True})
    markout_sell_spread_multiplier: Decimal = Field(default=ONE, ge=1, le=2, json_schema_extra={"is_updatable": True})
    markout_buy_size_multiplier: Decimal = Field(default=ONE, ge=Decimal("0.25"), le=1, json_schema_extra={"is_updatable": True})
    markout_sell_size_multiplier: Decimal = Field(default=ONE, ge=Decimal("0.25"), le=1, json_schema_extra={"is_updatable": True})
    buy_spreads: List[float] = Field(default=[0.0002, 0.0004, 0.0007], json_schema_extra={"is_updatable": True})
    sell_spreads: List[float] = Field(default=[0.0002, 0.0004, 0.0007], json_schema_extra={"is_updatable": True})
    buy_amounts_pct: List[Decimal] = Field(
        default=[Decimal("0.50"), Decimal("0.30"), Decimal("0.20")], json_schema_extra={"is_updatable": True}
    )
    sell_amounts_pct: List[Decimal] = Field(
        default=[Decimal("0.50"), Decimal("0.30"), Decimal("0.20")], json_schema_extra={"is_updatable": True}
    )
    leverage: int = 1
    position_mode: PositionMode = PositionMode.ONEWAY
    max_active_executors_by_level: int = 3
    position_profit_protection: bool = True
    clamp_to_breakeven: bool = True
    # Injected by the PerpMMGuarded supervisor from the reconciled connector
    # position and FIFO InventoryGuard.
    authoritative_signed_position_base: Optional[Decimal] = Field(default=None, exclude=True)
    authoritative_breakeven_price: Optional[Decimal] = Field(default=None, exclude=True)
    authoritative_inventory_lots: List[dict] = Field(default_factory=list, exclude=True)
    expected_exit_fee_rate: Decimal = Field(default=Decimal("0.0005"), ge=0, exclude=True)
    min_exit_edge: Decimal = Field(default=Decimal("0.0001"), ge=0, exclude=True)

    # Retained only because PMMister's shared analysis reads these fields. They
    # never drive signed targeting or sizing in this adapter.
    target_base_pct: Decimal = Field(default=ZERO, exclude=True)
    min_base_pct: Decimal = Field(default=Decimal("-0.35"), exclude=True)
    max_base_pct: Decimal = Field(default=Decimal("0.35"), exclude=True)

    @model_validator(mode="after")
    def validate_signed_inventory(self) -> "PMMisterGuardedConfig":
        if not _is_supported_perpetual_connector(self.connector_name):
            raise ValueError("PMMisterGuarded requires a supported perpetual connector (*_perpetual)")
        if self.inventory_mode != "SIGNED_NET":
            raise ValueError("PMMisterGuarded requires inventory_mode=SIGNED_NET")
        if self.position_mode != PositionMode.ONEWAY or self.leverage < 1:
            raise ValueError("PMMisterGuarded profile requires ONEWAY and leverage >= 1")
        if not ZERO < self.inventory_band_width <= Decimal("2") * self.max_abs_position_pct:
            raise ValueError("inventory_band_width must be in (0, 2*max_abs_position_pct]")
        if not ZERO <= self.min_skew <= Decimal("0.50"):
            raise ValueError("min_skew must be in [0, 0.50]")
        if len(self.buy_spreads) != len(self.buy_amounts_pct) or len(self.sell_spreads) != len(self.sell_amounts_pct):
            raise ValueError("each spread list must match its amount-weight list")
        if any(weight < ZERO or not weight.is_finite() for weight in self.buy_amounts_pct + self.sell_amounts_pct):
            raise ValueError("amount weights must be finite and non-negative")
        if sum(self.buy_amounts_pct + self.sell_amounts_pct, ZERO) <= ZERO:
            raise ValueError("combined BUY/SELL level weight must be positive")
        if (
            self.authoritative_signed_position_base is not None
            and not self.authoritative_signed_position_base.is_finite()
        ):
            raise ValueError("authoritative signed position must be finite")
        if self.authoritative_breakeven_price is not None and (
            not self.authoritative_breakeven_price.is_finite()
            or self.authoritative_breakeven_price <= ZERO
        ):
            raise ValueError("authoritative breakeven must be finite and positive")
        for score in (Decimal("-1"), ZERO, ONE):
            target, minimum, maximum = self.signed_bands(score)
            if not minimum < maximum:
                raise ValueError(f"degenerate signed range for trend score {score}: target={target}")
        return self

    def signed_bands(self, trend_score: Decimal) -> Tuple[Decimal, Decimal, Decimal]:
        target = max(
            -self.max_abs_position_pct,
            min(self.max_abs_position_pct, self.neutral_position_pct + self.max_inventory_shift * trend_score),
        )
        minimum = max(-self.max_abs_position_pct, target - self.inventory_band_width)
        maximum = min(self.max_abs_position_pct, target + self.inventory_band_width)
        return target, minimum, maximum

    def get_spreads_and_amounts_in_quote(self, trade_type: TradeType) -> Tuple[List[float], List[Decimal]]:
        weights = self.buy_amounts_pct if trade_type == TradeType.BUY else self.sell_amounts_pct
        total_weight = sum(self.buy_amounts_pct + self.sell_amounts_pct, ZERO)
        spreads = self.buy_spreads if trade_type == TradeType.BUY else self.sell_spreads
        return spreads, [self.total_amount_quote * weight / total_weight for weight in weights]

    def get_controller_class(self):
        return PMMisterGuarded


class PMMisterGuarded(_PMMister):
    config: PMMisterGuardedConfig

    async def update_processed_data(self):
        try:
            reference_price = self.market_data_provider.get_price_by_type(
                self.config.connector_name, self.config.trading_pair, PriceType.MidPrice
            )
        except Exception as exc:
            self.processed_data["reference_price"] = None
            raise ValueError("invalid reference mid price") from exc
        if reference_price is None or reference_price <= ZERO:
            self.processed_data["reference_price"] = None
            raise ValueError("invalid reference mid price")

        current_time = self.market_data_provider.time()
        self.price_history.append({"timestamp": current_time, "price": Decimal(str(reference_price))})
        if len(self.price_history) > self.max_price_history:
            self.price_history.pop(0)

        if self.config.tick_mode:
            spread_multiplier = (
                self.market_data_provider.get_trading_rules(
                    self.config.connector_name, self.config.trading_pair
                ).min_price_increment
                / reference_price
            )
        else:
            spread_multiplier = ONE

        self.processed_data = {
            "reference_price": Decimal(str(reference_price)),
            "spread_multiplier": spread_multiplier,
        }

    def determine_executor_actions(self) -> List[ExecutorAction]:
        reference = self.processed_data.get("reference_price")
        if (
            reference is None
            or Decimal(str(reference)) <= ZERO
            or self.config.authoritative_signed_position_base is None
        ):
            self.processed_data["position_state_available"] = False
            return []
        self.processed_data["position_state_available"] = True
        return super().determine_executor_actions()

    def stop_actions_proposal(self) -> List[ExecutorAction]:
        stop_actions: List[ExecutorAction] = []
        for executor in self.processed_data.get("executors_to_refresh", []):
            stop_actions.append(
                StopExecutorAction(
                    controller_id=self.config.id,
                    keep_position=True,
                    executor_id=executor.id,
                )
            )
        for executor in self.processed_data.get("executors_to_effectivize", []):
            stop_actions.append(
                StopExecutorAction(
                    controller_id=self.config.id,
                    keep_position=True,
                    executor_id=executor.id,
                )
            )
        return stop_actions

    def _update_position_state(self):
        reference_price = Decimal(str(self.processed_data.get("reference_price", "0")))
        allocation = Decimal(str(self.config.total_amount_quote))
        if reference_price <= ZERO or allocation <= ZERO:
            return

        authoritative = self.config.authoritative_signed_position_base
        if authoritative is None or not authoritative.is_finite():
            self.processed_data["position_state_available"] = False
            return
        signed_position_base = authoritative
        position_fees = ZERO
        realized_pnl = ZERO
        unrealized_pnl = ZERO
        for position in self.positions_held:
            if position.trading_pair != self.config.trading_pair or position.connector_name != self.config.connector_name:
                continue
            position_fees += Decimal(str(position.cum_fees_quote))
            realized_pnl += Decimal(str(position.realized_pnl_quote))
            unrealized_pnl += Decimal(str(position.unrealized_pnl_quote))

        absolute_position = abs(signed_position_base)
        signed_position_pct = signed_position_base * reference_price / allocation
        target, minimum, maximum = self.config.signed_bands(Decimal(str(self.config.trend_score)))
        range_width = maximum - minimum
        if range_width <= ZERO:
            raise RuntimeError("signed inventory range is degenerate")
        buy_skew = max(self.config.min_skew, min(ONE, (maximum - signed_position_pct) / range_width))
        sell_skew = max(self.config.min_skew, min(ONE, (signed_position_pct - minimum) / range_width))
        inventory_error = max(
            -ONE,
            min(ONE, (target - signed_position_pct) / self.config.inventory_band_width),
        )
        breakeven = self.config.authoritative_breakeven_price
        self.processed_data.update(
            {
                "position_state_available": True,
                "position_source": "RECONCILED_CONNECTOR",
                "signed_position_base": signed_position_base,
                "signed_position_pct": signed_position_pct,
                "target_position_pct": target,
                "min_position_pct": minimum,
                "max_position_pct": maximum,
                "inventory_error": inventory_error,
                "current_base_pct": signed_position_pct,
                "buy_skew": buy_skew,
                "sell_skew": sell_skew,
                "position_amount": absolute_position,
                "breakeven_price": breakeven,
                "unrealized_pnl_pct": unrealized_pnl / allocation,
                "strategy_position_realized_pnl_quote": realized_pnl,
                "strategy_position_fees_quote": position_fees,
            }
        )

    def _get_executable_levels(self, working_levels: set) -> List[str]:
        buy_missing = [f"buy_{i}" for i in range(len(self.config.buy_spreads)) if f"buy_{i}" not in working_levels]
        sell_missing = [f"sell_{i}" for i in range(len(self.config.sell_spreads)) if f"sell_{i}" not in working_levels]
        position = Decimal(str(self.processed_data.get("signed_position_pct", "0")))
        minimum = Decimal(str(self.processed_data.get("min_position_pct", "0")))
        maximum = Decimal(str(self.processed_data.get("max_position_pct", "0")))
        if position <= minimum:
            return buy_missing
        if position >= maximum:
            return sell_missing
        return buy_missing + sell_missing

    def create_actions_proposal(self) -> List[ExecutorAction]:
        levels = self.processed_data.get("levels_to_execute", [])
        if not levels:
            return []
        reference = Decimal(str(self.processed_data["reference_price"]))
        signed_base = Decimal(str(self.processed_data.get("signed_position_base", "0")))
        signed_pct = Decimal(str(self.processed_data.get("signed_position_pct", "0")))
        minimum = Decimal(str(self.processed_data.get("min_position_pct", "0")))
        maximum = Decimal(str(self.processed_data.get("max_position_pct", "0")))
        allocation = Decimal(str(self.config.total_amount_quote))
        breakeven = self.processed_data.get("breakeven_price")
        buy_spreads, buy_quotes = self.config.get_spreads_and_amounts_in_quote(TradeType.BUY)
        sell_spreads, sell_quotes = self.config.get_spreads_and_amounts_in_quote(TradeType.SELL)
        actions: List[ExecutorAction] = []

        for level_id in levels:
            side = self.get_trade_type_from_level_id(level_id)
            level = self.get_level_from_level_id(level_id)
            if side == TradeType.BUY:
                spread = Decimal(str(buy_spreads[level])) * self.config.markout_buy_spread_multiplier
                amount_quote = buy_quotes[level]
                skew = Decimal(str(self.processed_data["buy_skew"])) * self.config.markout_buy_size_multiplier
                price = reference * (ONE - spread)
                capacity_base = abs(signed_base) if signed_base < ZERO else max(ZERO, (maximum - signed_pct) * allocation / reference)
                is_reduction = signed_base < ZERO
            else:
                spread = Decimal(str(sell_spreads[level])) * self.config.markout_sell_spread_multiplier
                amount_quote = sell_quotes[level]
                skew = Decimal(str(self.processed_data["sell_skew"])) * self.config.markout_sell_size_multiplier
                price = reference * (ONE + spread)
                capacity_base = signed_base if signed_base > ZERO else max(ZERO, (signed_pct - minimum) * allocation / reference)
                is_reduction = signed_base > ZERO
            if self.config.position_profit_protection and is_reduction and self.config.authoritative_inventory_lots:
                inventory = InventoryGuard(
                    lots=[InventoryLot.from_dict(lot) for lot in self.config.authoritative_inventory_lots],
                    status=InventoryStatus.OWNED,
                )
                # Size first. Moving the price must not increase the protected FIFO quantity.
                capacity_base = min(capacity_base, amount_quote / price * skew)
                breakeven = inventory.economic_breakeven(
                    self.config.expected_exit_fee_rate + self.config.min_exit_edge,
                    requested_base=capacity_base,
                )
            if self.config.position_profit_protection and is_reduction and breakeven is not None:
                breakeven_decimal = Decimal(str(breakeven))
                if self.config.clamp_to_breakeven:
                    price = max(price, breakeven_decimal) if side == TradeType.SELL else min(price, breakeven_decimal)
                else:
                    profitable = price >= breakeven_decimal if side == TradeType.SELL else price <= breakeven_decimal
                    if not profitable:
                        continue
            amount = self.market_data_provider.quantize_order_amount(
                self.config.connector_name,
                self.config.trading_pair,
                min(amount_quote / price * skew, capacity_base),
            )
            if amount <= ZERO:
                continue
            executor_config = self.get_executor_config(level_id, price, amount)
            if executor_config is not None:
                actions.append(CreateExecutorAction(controller_id=self.config.id, executor_config=executor_config))
        return actions

    def get_custom_info(self) -> dict:
        keys = (
            "signed_position_base",
            "signed_position_pct",
            "target_position_pct",
            "min_position_pct",
            "max_position_pct",
            "inventory_error",
            "buy_skew",
            "sell_skew",
            "breakeven_price",
            "position_state_available",
            "position_source",
        )
        return {key: self.processed_data.get(key) for key in keys}


PMMisterSignedConfig = PMMisterGuardedConfig
PMMisterSigned = PMMisterGuarded
