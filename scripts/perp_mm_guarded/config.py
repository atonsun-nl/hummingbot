"""Pure-Python configuration for Ancient Finch 2.0 (no Hummingbot imports)."""

from __future__ import annotations

import math
import warnings
from decimal import Decimal
from enum import Enum
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, ConfigDict, Field, computed_field, field_validator, model_validator


def _to_decimal(value: object) -> Decimal:
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Decimal value must be finite")
        return value
    if isinstance(value, bool):
        raise ValueError("boolean is not a valid Decimal")
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("float value must be finite")
        return Decimal(str(value))
    if isinstance(value, str):
        result = Decimal(value)
        if not result.is_finite():
            raise ValueError("Decimal value must be finite")
        return result
    raise ValueError(f"cannot convert {type(value)!r} to Decimal")


def _to_decimal_list(value: object) -> List[Decimal]:
    if value is None:
        raise ValueError("list value is required")
    if isinstance(value, str):
        parts = [part.strip() for part in value.split(",") if part.strip()]
        return [_to_decimal(part) for part in parts]
    if isinstance(value, (list, tuple)):
        return [_to_decimal(item) for item in value]
    raise ValueError("expected a list of decimals")


class MarketRegime(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class ExecutionState(str, Enum):
    WARMUP = "WARMUP"
    LOW_PMM = "LOW_PMM"
    MEDIUM_SAFE = "MEDIUM_SAFE"
    HIGH_GRID_LONG = "HIGH_GRID_LONG"
    HIGH_GRID_SHORT = "HIGH_GRID_SHORT"
    HIGH_SAFE = "HIGH_SAFE"
    DATA_HOLD = "DATA_HOLD"
    TRANSITION = "TRANSITION"
    HALT = "HALT"


class GridDirection(str, Enum):
    LONG = "LONG"
    SHORT = "SHORT"


class RiskPolicyId(str, Enum):
    LOW_PMM_SIGNED = "LOW_PMM_SIGNED"
    HIGH_GRID_LONG = "HIGH_GRID_LONG"
    HIGH_GRID_SHORT = "HIGH_GRID_SHORT"
    REDUCTION_ONLY = "REDUCTION_ONLY"


class MediumPositionPolicy(str, Enum):
    HOLD = "HOLD"
    HOLD_OR_REDUCE = "HOLD_OR_REDUCE"
    REDUCE_TO_NEUTRAL = "REDUCE_TO_NEUTRAL"
    REDUCE_TO_ZERO = "REDUCE_TO_ZERO"
    FORCE_CLOSE = "FORCE_CLOSE"


class MarketType(str, Enum):
    PERPETUAL = "perpetual"
    SPOT = "spot"


class BasisMode(str, Enum):
    SAME_MARKET = "SAME_MARKET"
    ABSOLUTE_MATCHED_PERP = "ABSOLUTE_MATCHED_PERP"
    ROLLING_EXPECTED_BASIS = "ROLLING_EXPECTED_BASIS"


class InventoryMode(str, Enum):
    SIGNED_NET = "SIGNED_NET"


class FeeAssumptionMode(str, Enum):
    MAKER_TAKER_CONSERVATIVE = "MAKER_TAKER_CONSERVATIVE"


class ReservationMode(str, Enum):
    ATOMIC_WORST_CASE = "ATOMIC_WORST_CASE"


class PositionModeName(str, Enum):
    ONEWAY = "ONEWAY"
    HEDGE = "HEDGE"


_DEFAULT_CAPACITY_POLICY: Dict[ExecutionState, RiskPolicyId] = {
    ExecutionState.LOW_PMM: RiskPolicyId.LOW_PMM_SIGNED,
    ExecutionState.HIGH_GRID_LONG: RiskPolicyId.HIGH_GRID_LONG,
    ExecutionState.HIGH_GRID_SHORT: RiskPolicyId.HIGH_GRID_SHORT,
    ExecutionState.WARMUP: RiskPolicyId.REDUCTION_ONLY,
    ExecutionState.MEDIUM_SAFE: RiskPolicyId.REDUCTION_ONLY,
    ExecutionState.HIGH_SAFE: RiskPolicyId.REDUCTION_ONLY,
    ExecutionState.DATA_HOLD: RiskPolicyId.REDUCTION_ONLY,
    ExecutionState.TRANSITION: RiskPolicyId.REDUCTION_ONLY,
    ExecutionState.HALT: RiskPolicyId.REDUCTION_ONLY,
}


class AncientFinchCoreConfig(BaseModel):
    """Analytics, grid, PMM and risk parameters from TZ §§6–16."""

    model_config = ConfigDict(extra="forbid", arbitrary_types_allowed=True)

    strategy_id: str = "perp_mm_guarded"
    strategy_initial_equity_quote: Decimal = Field(default=Decimal("10000"))
    execution_connector: str = "binance_perpetual"
    execution_trading_pair: str = "BTC-USDT"
    candles_connector: str = "binance_perpetual"
    candles_trading_pair: str = "BTC-USDT"
    candle_interval: str = "5m"
    market_type: MarketType = MarketType.PERPETUAL
    position_mode: PositionModeName = PositionModeName.ONEWAY
    leverage: int = 1
    enable_high_grid: bool = False
    pmm_continuous_quoting: bool = True
    medium_position_policy: MediumPositionPolicy = MediumPositionPolicy.HOLD
    basis_mode: BasisMode = BasisMode.SAME_MARKET
    data_hold_timeout: int = 900
    healthy_observations_to_resume: int = 2
    risk_day_timezone: str = "UTC"
    strategy_drawdown_limit_pct: Decimal = Field(default=Decimal("0.05"))
    account_emergency_drawdown_pct: Decimal = Field(default=Decimal("0.10"))
    account_margin_ratio_critical: Decimal = Field(default=Decimal("0.80"))
    liquidation_distance_critical_pct: Decimal = Field(default=Decimal("0.05"))
    execution_price_stale_seconds: int = 10
    execution_data_halt_seconds: int = 30
    candle_close_grace_seconds: int = 90
    basis_limit: Decimal = Field(default=Decimal("0.0030"))
    basis_halt_confirm_bars: int = 3

    natr_length: int = 14
    regime_lookback: int = 2016
    expansion_lookback: int = 288
    min_warmup_candles: Optional[int] = None
    low_enter_rank: Decimal = Field(default=Decimal("0.30"))
    low_exit_rank: Decimal = Field(default=Decimal("0.45"))
    high_enter_rank: Decimal = Field(default=Decimal("0.75"))
    high_exit_rank: Decimal = Field(default=Decimal("0.60"))
    high_expansion_enter: Decimal = Field(default=Decimal("1.10"))
    high_expansion_exit: Decimal = Field(default=Decimal("1.05"))
    emergency_high_rank: Decimal = Field(default=Decimal("0.90"))
    low_confirm_bars: int = 3
    high_confirm_bars: int = 2
    exit_confirm_bars: int = 3
    min_state_bars: int = 3

    trend_lookback: int = 12
    trend_threshold: Decimal = Field(default=Decimal("0.20"))
    trend_confirm_bars: int = 2
    trend_asymmetry_weight: Decimal = Field(default=Decimal("0.60"))
    trend_efficiency_weight: Decimal = Field(default=Decimal("0.40"))
    natr_spread_fraction: Decimal = Field(default=Decimal("0.35"))
    grid_depth_z_slope: Decimal = Field(default=Decimal("0.25"))
    grid_depth_min: Decimal = Field(default=Decimal("1"))
    grid_depth_max: Decimal = Field(default=Decimal("1.75"))
    grid_min_spread_ticks: Decimal = Field(default=Decimal("2"))
    grid_min_spread_atr: Decimal = Field(default=Decimal("0.5"))
    grid_take_profit_atr: Decimal = Field(default=Decimal("0.75"))
    grid_near_atr: Decimal = Field(default=Decimal("0.35"))
    grid_far_atr: Decimal = Field(default=Decimal("3.0"))
    grid_stop_atr: Decimal = Field(default=Decimal("4.5"))
    grid_rebuild_atr_fraction: Decimal = Field(default=Decimal("0.5"))
    grid_rebuild_price_change: Decimal = Field(default=Decimal("0.15"))
    markout_weight_1s: Decimal = Field(default=Decimal("0.10"))
    markout_weight_5s: Decimal = Field(default=Decimal("0.40"))
    markout_weight_15s: Decimal = Field(default=Decimal("0.30"))
    markout_weight_30s: Decimal = Field(default=Decimal("0.20"))
    markout_alpha: Decimal = Field(default=Decimal("0.10"))
    markout_deadzone: Decimal = Field(default=Decimal("2"))
    markout_spread_slope: Decimal = Field(default=Decimal("5"))
    markout_size_slope: Decimal = Field(default=Decimal("10"))
    markout_cooldown_slope: Decimal = Field(default=Decimal("5"))
    markout_spread_min: Decimal = Field(default=Decimal("1"))
    markout_spread_max: Decimal = Field(default=Decimal("2"))
    markout_size_min: Decimal = Field(default=Decimal("0.25"))
    markout_size_max: Decimal = Field(default=Decimal("1"))
    markout_cooldown_min: Decimal = Field(default=Decimal("1"))
    markout_cooldown_max: Decimal = Field(default=Decimal("3"))
    bb_length: int = 20
    bb_std: Decimal = Field(default=Decimal("2"))

    inventory_epsilon: Decimal = Field(default=Decimal("1e-12"))
    trend_epsilon: Decimal = Field(default=Decimal("1e-12"))
    bb_epsilon: Decimal = Field(default=Decimal("1e-12"))
    volatility_epsilon: Decimal = Field(default=Decimal("1e-12"))

    inventory_mode: InventoryMode = InventoryMode.SIGNED_NET
    neutral_position_pct: Decimal = Field(default=Decimal("0.00"))
    max_inventory_shift: Decimal = Field(default=Decimal("0.15"))
    inventory_band_width: Decimal = Field(default=Decimal("0.20"))
    max_pmm_allocation_pct: Decimal = Field(default=Decimal("0.10"))
    max_abs_position_pct: Decimal = Field(default=Decimal("0.35"))
    min_skew: Decimal = Field(default=Decimal("0.10"))
    buy_amounts_pct: List[Decimal] = Field(
        default_factory=lambda: [Decimal("0.50"), Decimal("0.30"), Decimal("0.20")]
    )
    sell_amounts_pct: List[Decimal] = Field(
        default_factory=lambda: [Decimal("0.50"), Decimal("0.30"), Decimal("0.20")]
    )
    buy_spread_multipliers: List[Decimal] = Field(
        default_factory=lambda: [Decimal("1"), Decimal("2"), Decimal("3.5")]
    )
    sell_spread_multipliers: List[Decimal] = Field(
        default_factory=lambda: [Decimal("1"), Decimal("2"), Decimal("3.5")]
    )
    executor_refresh_time: int = 30
    buy_cooldown_time: int = 60
    sell_cooldown_time: int = 60
    buy_position_effectivization_time: int = 120
    sell_position_effectivization_time: int = 120
    max_active_executors_by_level: int = 3
    position_profit_protection: bool = True

    max_grid_allocation_pct: Decimal = Field(default=Decimal("0.10"))
    max_strategy_exposure_pct: Decimal = Field(default=Decimal("0.15"))
    risk_per_grid_cycle: Decimal = Field(default=Decimal("0.0025"))
    stop_slippage_buffer: Decimal = Field(default=Decimal("0.0020"))
    max_open_orders: int = 3
    max_orders_per_batch: int = 1
    order_frequency: int = 3
    keep_position: bool = False
    execution_edge_buffer: Decimal = Field(default=Decimal("0.0002"))
    min_exit_edge: Decimal = Field(default=Decimal("0.0001"))
    fee_assumption_mode: FeeAssumptionMode = FeeAssumptionMode.MAKER_TAKER_CONSERVATIVE
    expected_open_fee_rate_override: Optional[Decimal] = Field(default=Decimal("0.0002"))
    expected_close_fee_rate_override: Optional[Decimal] = Field(default=Decimal("0.0005"))

    daily_strategy_loss_limit_pct: Decimal = Field(default=Decimal("0.02"))
    max_consecutive_order_failures: int = 3
    transition_timeout: int = 180
    maker_close_grace_period: int = 60
    reservation_mode: ReservationMode = ReservationMode.ATOMIC_WORST_CASE
    require_exclusive_pair_ownership: bool = True
    min_markout_samples: int = 20
    capacity_policy_map: Dict[ExecutionState, RiskPolicyId] = Field(
        default_factory=lambda: dict(_DEFAULT_CAPACITY_POLICY)
    )

    @field_validator(
        "strategy_initial_equity_quote",
        "strategy_drawdown_limit_pct",
        "account_emergency_drawdown_pct",
        "account_margin_ratio_critical",
        "liquidation_distance_critical_pct",
        "basis_limit",
        "low_enter_rank",
        "low_exit_rank",
        "high_enter_rank",
        "high_exit_rank",
        "high_expansion_enter",
        "high_expansion_exit",
        "emergency_high_rank",
        "trend_threshold",
        "bb_std",
        "inventory_epsilon",
        "trend_epsilon",
        "bb_epsilon",
        "volatility_epsilon",
        "neutral_position_pct",
        "max_inventory_shift",
        "inventory_band_width",
        "max_pmm_allocation_pct",
        "max_abs_position_pct",
        "min_skew",
        "max_grid_allocation_pct",
        "max_strategy_exposure_pct",
        "risk_per_grid_cycle",
        "stop_slippage_buffer",
        "execution_edge_buffer",
        "min_exit_edge",
        "daily_strategy_loss_limit_pct",
        "expected_open_fee_rate_override",
        "expected_close_fee_rate_override",
        mode="before",
    )
    @classmethod
    def _parse_optional_decimal(cls, value: object) -> object:
        if value is None or value == "":
            return None
        return _to_decimal(value)

    @field_validator(
        "buy_amounts_pct",
        "sell_amounts_pct",
        "buy_spread_multipliers",
        "sell_spread_multipliers",
        mode="before",
    )
    @classmethod
    def _parse_decimal_lists(cls, value: object) -> List[Decimal]:
        return _to_decimal_list(value)

    @field_validator("capacity_policy_map", mode="before")
    @classmethod
    def _parse_capacity_map(cls, value: object) -> Dict[ExecutionState, RiskPolicyId]:
        if value is None:
            return dict(_DEFAULT_CAPACITY_POLICY)
        if not isinstance(value, dict):
            raise ValueError("capacity_policy_map must be a dict")
        parsed: Dict[ExecutionState, RiskPolicyId] = {}
        for key, raw in value.items():
            state = key if isinstance(key, ExecutionState) else ExecutionState(str(key))
            policy = raw if isinstance(raw, RiskPolicyId) else RiskPolicyId(str(raw))
            parsed[state] = policy
        return parsed

    @field_validator("risk_day_timezone")
    @classmethod
    def _validate_risk_day_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError, TypeError) as exc:
            raise ValueError(f"unknown risk_day_timezone: {value}") from exc
        return value

    @computed_field  # type: ignore[prop-decorator]
    @property
    def required_warmup_candles(self) -> int:
        return max(
            self.regime_lookback + self.natr_length,
            self.expansion_lookback + self.natr_length,
            self.bb_length,
            self.trend_lookback + 1,
        )

    def signed_inventory_bounds(self, trend_score: Decimal) -> Tuple[Decimal, Decimal, Decimal]:
        target = self.neutral_position_pct + self.max_inventory_shift * trend_score
        target = max(-self.max_abs_position_pct, min(self.max_abs_position_pct, target))
        min_pct = max(-self.max_abs_position_pct, target - self.inventory_band_width)
        max_pct = min(self.max_abs_position_pct, target + self.inventory_band_width)
        return target, min_pct, max_pct

    @model_validator(mode="after")
    def _validate_reference_invariants(self) -> "AncientFinchCoreConfig":
        positive_periods = {
            "natr_length": self.natr_length,
            "regime_lookback": self.regime_lookback,
            "expansion_lookback": self.expansion_lookback,
            "low_confirm_bars": self.low_confirm_bars,
            "high_confirm_bars": self.high_confirm_bars,
            "exit_confirm_bars": self.exit_confirm_bars,
            "min_state_bars": self.min_state_bars,
            "trend_lookback": self.trend_lookback,
            "trend_confirm_bars": self.trend_confirm_bars,
            "bb_length": self.bb_length,
            "min_markout_samples": self.min_markout_samples,
            "healthy_observations_to_resume": self.healthy_observations_to_resume,
            "data_hold_timeout": self.data_hold_timeout,
            "max_open_orders": self.max_open_orders,
            "leverage": self.leverage,
        }
        for name, value in positive_periods.items():
            if int(value) <= 0:
                raise ValueError(f"{name} must be a positive integer")

        ranks = (
            self.low_enter_rank,
            self.low_exit_rank,
            self.high_enter_rank,
            self.high_exit_rank,
            self.emergency_high_rank,
        )
        if any(rank < Decimal("0") or rank > Decimal("1") for rank in ranks):
            raise ValueError("percentile thresholds must lie in [0, 1]")
        if not (self.low_enter_rank < self.low_exit_rank):
            raise ValueError("low_enter_rank must be < low_exit_rank")
        if not (self.high_exit_rank < self.high_enter_rank):
            raise ValueError("high_exit_rank must be < high_enter_rank")
        if not (Decimal("0") < self.trend_threshold <= Decimal("1")):
            raise ValueError("trend_threshold must be in (0, 1]")
        package_coefficients = (
            self.trend_asymmetry_weight,
            self.trend_efficiency_weight,
            self.natr_spread_fraction,
            self.grid_depth_z_slope,
            self.grid_depth_min,
            self.grid_depth_max,
            self.grid_min_spread_ticks,
            self.grid_min_spread_atr,
            self.grid_take_profit_atr,
            self.grid_near_atr,
            self.grid_far_atr,
            self.grid_stop_atr,
            self.grid_rebuild_atr_fraction,
            self.grid_rebuild_price_change,
            self.markout_weight_1s,
            self.markout_weight_5s,
            self.markout_weight_15s,
            self.markout_weight_30s,
            self.markout_alpha,
            self.markout_deadzone,
            self.markout_spread_slope,
            self.markout_size_slope,
            self.markout_cooldown_slope,
            self.markout_spread_min,
            self.markout_spread_max,
            self.markout_size_min,
            self.markout_size_max,
            self.markout_cooldown_min,
            self.markout_cooldown_max,
        )
        if any(value < 0 or not value.is_finite() for value in package_coefficients):
            raise ValueError("package coefficients must be finite and non-negative")
        if self.trend_asymmetry_weight + self.trend_efficiency_weight <= 0:
            raise ValueError("trend weights must have a positive sum")
        if min(self.markout_spread_slope, self.markout_size_slope, self.markout_cooldown_slope) <= 0:
            raise ValueError("markout slopes must be strictly positive")
        if self.markout_alpha <= 0 or self.markout_alpha > 1:
            raise ValueError("markout_alpha must be in (0, 1]")
        if not (
            self.grid_depth_min <= self.grid_depth_max
            and self.markout_spread_min <= self.markout_spread_max
            and self.markout_size_min <= self.markout_size_max
            and self.markout_cooldown_min <= self.markout_cooldown_max
        ):
            raise ValueError("package coefficient clamps must be ordered min <= max")

        for name, value in (
            ("inventory_epsilon", self.inventory_epsilon),
            ("trend_epsilon", self.trend_epsilon),
            ("bb_epsilon", self.bb_epsilon),
            ("volatility_epsilon", self.volatility_epsilon),
        ):
            if value <= 0:
                raise ValueError(f"{name} must be finite and strictly positive")

        if self.strategy_initial_equity_quote <= 0:
            raise ValueError("strategy_initial_equity_quote must be strictly positive")

        for name, value in (
            ("max_pmm_allocation_pct", self.max_pmm_allocation_pct),
            ("max_abs_position_pct", self.max_abs_position_pct),
            ("max_grid_allocation_pct", self.max_grid_allocation_pct),
            ("max_strategy_exposure_pct", self.max_strategy_exposure_pct),
        ):
            if not (Decimal("0") < value <= Decimal("1")):
                raise ValueError(f"{name} must be in (0, 1]")
        if self.max_pmm_allocation_pct * self.max_abs_position_pct > self.max_strategy_exposure_pct:
            raise ValueError("max_pmm_allocation_pct * max_abs_position_pct exceeds max_strategy_exposure_pct")
        if not (Decimal("0") < self.inventory_band_width <= Decimal("2") * self.max_abs_position_pct):
            raise ValueError("inventory_band_width must be in (0, 2 * max_abs_position_pct]")
        if not (-self.max_abs_position_pct <= self.neutral_position_pct <= self.max_abs_position_pct):
            raise ValueError("neutral_position_pct outside ±max_abs_position_pct")
        if not (Decimal("0") <= self.max_inventory_shift <= Decimal("2") * self.max_abs_position_pct):
            raise ValueError("max_inventory_shift outside [0, 2 * max_abs_position_pct]")
        if not (Decimal("0") <= self.min_skew <= Decimal("0.50")):
            raise ValueError("min_skew must be in [0, 0.50]")

        for score in (Decimal("-1"), Decimal("0"), Decimal("1")):
            _, min_pct, max_pct = self.signed_inventory_bounds(score)
            if not (min_pct < max_pct):
                raise ValueError("signed inventory range must satisfy min_position_pct < max_position_pct")
            if max_pct - min_pct <= self.inventory_epsilon:
                raise ValueError("signed inventory range is degenerate")

        for name, value in (
            ("risk_per_grid_cycle", self.risk_per_grid_cycle),
            ("stop_slippage_buffer", self.stop_slippage_buffer),
            ("strategy_drawdown_limit_pct", self.strategy_drawdown_limit_pct),
            ("account_emergency_drawdown_pct", self.account_emergency_drawdown_pct),
            ("account_margin_ratio_critical", self.account_margin_ratio_critical),
            ("liquidation_distance_critical_pct", self.liquidation_distance_critical_pct),
            ("daily_strategy_loss_limit_pct", self.daily_strategy_loss_limit_pct),
        ):
            if not (Decimal("0") < value < Decimal("1")):
                raise ValueError(f"{name} must be in (0, 1)")

        for name, value in (
            ("execution_edge_buffer", self.execution_edge_buffer),
            ("min_exit_edge", self.min_exit_edge),
        ):
            if value < 0:
                raise ValueError(f"{name} must be finite and non-negative")
        for name, value in (
            ("expected_open_fee_rate_override", self.expected_open_fee_rate_override),
            ("expected_close_fee_rate_override", self.expected_close_fee_rate_override),
        ):
            if value is not None and value < 0:
                raise ValueError(f"{name} must be finite and non-negative")

        self._validate_level_arrays()
        self._validate_capacity_map()
        self._validate_reference_market()

        required = self.required_warmup_candles
        if self.min_warmup_candles is None or self.min_warmup_candles < required:
            if self.min_warmup_candles is not None:
                warnings.warn(
                    f"min_warmup_candles raised from {self.min_warmup_candles} to {required}",
                    stacklevel=2,
                )
            object.__setattr__(self, "min_warmup_candles", required)
        return self

    def _validate_level_arrays(self) -> None:
        pairs = (
            ("buy_amounts_pct", self.buy_amounts_pct, "buy_spread_multipliers", self.buy_spread_multipliers),
            ("sell_amounts_pct", self.sell_amounts_pct, "sell_spread_multipliers", self.sell_spread_multipliers),
        )
        for amount_name, amounts, spread_name, spreads in pairs:
            if not amounts or not spreads:
                raise ValueError(f"{amount_name} and {spread_name} must be non-empty")
            if len(amounts) != len(spreads):
                raise ValueError(f"{amount_name} length must match {spread_name}")
            if any(item < 0 for item in amounts + spreads):
                raise ValueError("spread/amount weights must be finite and non-negative")
        weights_total = sum(self.buy_amounts_pct) + sum(self.sell_amounts_pct)
        if weights_total <= 0:
            raise ValueError("weights_total must be > 0")

    def _validate_capacity_map(self) -> None:
        missing = [state for state in ExecutionState if state not in self.capacity_policy_map]
        if missing:
            raise ValueError(f"capacity_policy_map missing states: {missing}")
        for state, policy in self.capacity_policy_map.items():
            if state == ExecutionState.LOW_PMM:
                if policy != RiskPolicyId.LOW_PMM_SIGNED:
                    raise ValueError("LOW_PMM must map to LOW_PMM_SIGNED")
            elif state == ExecutionState.HIGH_GRID_LONG:
                if policy != RiskPolicyId.HIGH_GRID_LONG:
                    raise ValueError("HIGH_GRID_LONG policy mismatch")
            elif state == ExecutionState.HIGH_GRID_SHORT:
                if policy != RiskPolicyId.HIGH_GRID_SHORT:
                    raise ValueError("HIGH_GRID_SHORT policy mismatch")
            elif policy != RiskPolicyId.REDUCTION_ONLY:
                raise ValueError(f"{state.value} must be REDUCTION_ONLY")
        if self.reservation_mode != ReservationMode.ATOMIC_WORST_CASE:
            raise ValueError("reference profile requires ATOMIC_WORST_CASE reservation_mode")
        if not self.require_exclusive_pair_ownership:
            raise ValueError("reference profile requires exclusive pair ownership")

    def _validate_reference_market(self) -> None:
        supported = {
            "binance_perpetual",
            "binance_perpetual_testnet",
            "bitfinex_perpetual",
            "bitfinex_perpetual_testnet",
        }
        exec_name = (self.execution_connector or "").strip().lower()
        if exec_name not in supported and not (
            exec_name.endswith("_perpetual") or exec_name.endswith("_perpetual_testnet")
        ):
            raise ValueError(
                "Ancient Finch profile requires a perpetual execution_connector "
                "(e.g. binance_perpetual or bitfinex_perpetual)"
            )
        if self.basis_mode == BasisMode.SAME_MARKET:
            if self.candles_connector != self.execution_connector:
                raise ValueError("Ancient Finch SAME_MARKET profile requires candles and execution on the same connector")
            if self.candles_trading_pair != self.execution_trading_pair:
                raise ValueError("Ancient Finch SAME_MARKET profile requires one matched trading pair")
        if self.market_type != MarketType.PERPETUAL:
            raise ValueError("Ancient Finch profile requires market_type=perpetual")
        if self.position_mode != PositionModeName.ONEWAY:
            raise ValueError("reference perpetual profile requires ONEWAY")
        if self.leverage < 1:
            raise ValueError("reference perpetual profile requires leverage >= 1")
