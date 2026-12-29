"""Hummingbot Strategy V2 supervisor for Ancient Finch 2.0.

The exchange-independent calculations live in sibling modules.  This file is
the deliberately thin integration boundary: it owns both controllers, runs the
data/risk state machines before enabling either one, and wraps every executor
order placement with the atomic net-position guard.
"""

from __future__ import annotations

import logging
import threading
import uuid
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Dict, List, Optional

import numpy as np
import pandas as pd
from pydantic import Field, model_validator

from hummingbot.client.settings import AllConnectorSettings
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.clock import Clock
from hummingbot.core.data_type.common import MarketDict, OrderType, PositionAction, PositionMode, PositionSide, TradeType
from hummingbot.core.event.events import (
    FundingPaymentCompletedEvent,
    MarketOrderFailureEvent,
    OrderCancelledEvent,
    OrderExpiredEvent,
    OrderFilledEvent,
)
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase
from hummingbot.strategy_v2.models.base import RunnableStatus
from hummingbot.strategy_v2.executors.executor_base import OrderSubmissionPending
from hummingbot.core.data_type.trade_fee import TradeFeeBase
from hummingbot.strategy_v2.models.executor_actions import StopExecutorAction

from .bollinger import BollingerMetrics, calculate_bollinger
from .capacity_policy import (
    calculate_grid_total_exposure_limit,
    reduction_to_neutral_base,
    worst_case_total_exposure_quote,
)
from .config import (
    AncientFinchCoreConfig,
    BasisMode,
    ExecutionState,
    GridDirection,
    MarketRegime,
    MediumPositionPolicy,
)
from .data_guard import DataGuardState, DataHealthInput, DataQualityGuard
from .grid_geometry import GridGeometry
from .grid_risk import GridRiskResult, PositionLot, position_lot_risk_to_stop
from .inventory_guard import InventoryGuard, InventoryLot, InventorySide
from .markout_tracker import FillSide, MarkoutTracker
from .net_position_guard import GuardContext, NetPositionGuard, OrderIntent, OrderReservation, OrderSide, ReservationState
from .regime_engine import (
    RegimeDecision,
    RegimeEngine,
    RegimeMetrics,
    RegimeNotReady,
    incremental_regime_metrics,
    wilder_atr,
)
from .risk_manager import RiskDecision, RiskManager, emergency_close_slippage_ok, risk_day_identifier
from .state_machine import AncientFinchStateMachine, StateDecision, TransitionContext
from .state_store import AtomicStateStore, RecoveryMode, config_hash
from .strategy_ledger import LedgerSide, StrategyLedger
from .trend_engine import TrendDirection, TrendEngine, TrendMetrics


ZERO = Decimal("0")
_LOG = logging.getLogger(__name__)


def interval_seconds(interval: str) -> int:
    """Convert Hummingbot candle intervals without accepting ambiguous units."""

    if len(interval) < 2 or not interval[:-1].isdigit():
        raise ValueError(f"invalid candle interval: {interval}")
    value = int(interval[:-1])
    multipliers = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    try:
        return value * multipliers[interval[-1].lower()]
    except KeyError as exc:
        raise ValueError(f"unsupported candle interval: {interval}") from exc


def normalize_timestamp(value: object) -> int:
    timestamp = int(float(value))
    if timestamp > 10_000_000_000:
        timestamp //= 1000
    return timestamp


def grid_rebuild_required(
    previous: GridGeometry,
    current: GridGeometry,
    atr_fraction: Decimal = Decimal("0.5"),
    price_change: Decimal = Decimal("0.15"),
) -> bool:
    if previous.direction != current.direction:
        return True
    atr_distance = current.execution_mid * current.natr
    if abs(current.execution_mid - previous.execution_mid) > atr_fraction * atr_distance:
        return True
    for old, new in (
        (previous.start_price, current.start_price),
        (previous.end_price, current.end_price),
        (previous.limit_price, current.limit_price),
    ):
        if old <= ZERO or abs(new - old) / old > price_change:
            return True
    return False


class AncientFinchV2Config(StrategyV2ConfigBase, AncientFinchCoreConfig):
    script_file_name: str = "perp_mm_guarded_v2.py"
    controllers_config: List[str] = Field(
        default_factory=lambda: ["pmm_mister_guarded.yml"]
    )
    pmm_controller_id: str = "pmm_mister_guarded"
    grid_controller_id: str = "perp_mm_grid"
    state_path: str = "data/perp_mm_guarded_state.json"
    shadow_mode: bool = True
    account_equity_source: str = "BINANCE_MARGIN_BALANCE"

    @model_validator(mode="after")
    def validate_runtime(self) -> "AncientFinchV2Config":
        if self.enable_high_grid:
            raise ValueError("perp_mm_guarded is PMM-only; HIGH_GRID requires an integrated approved-level executor")
        if self.basis_mode != BasisMode.SAME_MARKET:
            raise ValueError("Only SAME_MARKET has a synchronized basis implementation")
        if self.controllers_config != ["pmm_mister_guarded.yml"]:
            raise ValueError("PMM profile requires controllers_config=[pmm_mister_guarded.yml]")
        if self.execution_connector not in AllConnectorSettings.get_connector_settings():
            raise ValueError(f"Connector is not installed: {self.execution_connector}")
        if self.account_equity_source == "BINANCE_MARGIN_BALANCE" and self.execution_connector not in {
            "binance_perpetual", "binance_perpetual_testnet"
        }:
            raise ValueError("BINANCE_MARGIN_BALANCE requires the Binance perpetual connector")
        if not self.state_path.strip():
            raise ValueError("state_path cannot be empty")
        allowed_equity_sources = {
            "BINANCE_MARGIN_BALANCE",
            "BITFINEX_MARGIN_BALANCE",
            "CONNECTOR_BALANCE",
        }
        if self.account_equity_source not in allowed_equity_sources:
            raise ValueError(
                f"Ancient Finch profile requires account_equity_source in {sorted(allowed_equity_sources)}"
            )
        if self.expected_open_fee_rate_override is None or self.expected_close_fee_rate_override is None:
            raise ValueError("Ancient Finch live profile requires explicit open and close fee rates")
        return self

    def update_markets(self, markets: MarketDict) -> MarketDict:
        return markets.add_or_update(self.execution_connector, self.execution_trading_pair)


class AncientFinchV2(StrategyV2Base):
    """Single-owner supervisor with an atomic common placement boundary."""

    def __init__(self, connectors: Dict[str, ConnectorBase], config: AncientFinchV2Config):
        super().__init__(connectors, config)
        self.config = config
        self._placement_lock = threading.RLock()
        self._store = AtomicStateStore(config.state_path)
        self._config_hash = config_hash(config)
        self._persist_ready = False
        self._recovery_blocked = False
        self._prepared_orders = {}
        self._last_persist_future = None
        self._pending_fees = {}
        self._recovered_unbound_ids = set()
        self._financial_identity = {
            "strategy_id": config.strategy_id,
            "connector": config.execution_connector,
            "trading_pair": config.execution_trading_pair,
        }

        self.regime_engine = RegimeEngine(config)
        self.trend_engine = TrendEngine(config)
        self.data_guard = DataQualityGuard(config)
        self.state_machine = AncientFinchStateMachine(config)
        self.ledger = StrategyLedger(config.strategy_initial_equity_quote)
        self.inventory_guard = InventoryGuard()
        self.markout = MarkoutTracker(
            min_samples=config.min_markout_samples,
            alpha=config.markout_alpha,
            weight_1s=config.markout_weight_1s,
            weight_5s=config.markout_weight_5s,
            weight_15s=config.markout_weight_15s,
            weight_30s=config.markout_weight_30s,
            deadzone=config.markout_deadzone,
            spread_slope=config.markout_spread_slope,
            size_slope=config.markout_size_slope,
            cooldown_slope=config.markout_cooldown_slope,
            spread_min=config.markout_spread_min,
            spread_max=config.markout_spread_max,
            size_min=config.markout_size_min,
            size_max=config.markout_size_max,
            cooldown_min=config.markout_cooldown_min,
            cooldown_max=config.markout_cooldown_max,
        )
        self.risk_manager = RiskManager(config)
        self.net_guard = NetPositionGuard(persist=self._persist_reservations)

        self._last_regime: Optional[RegimeDecision] = None
        self._last_trend: Optional[TrendMetrics] = None
        self._last_bollinger: Optional[BollingerMetrics] = None
        self._last_grid_geometry: Optional[GridGeometry] = None
        self._pending_grid_geometry: Optional[GridGeometry] = None
        self._pending_grid_risk: Optional[GridRiskResult] = None
        self._last_state_decision: Optional[StateDecision] = None
        self._last_data_decision = None
        self._last_risk_decision: Optional[RiskDecision] = None
        self._last_closed_candles = pd.DataFrame()
        self._indicator_context_cache: Optional[dict] = None
        self._grid_parent_remaining_loss_quote = ZERO
        self._grid_approval_id: Optional[str] = None
        self._grid_approval_created_at: Optional[Decimal] = None
        self._consecutive_order_failures = 0
        self._reservations_reconciled = False
        self._ledger_reconciled = False
        self._recovery_reason = "STATE_NOT_LOADED"
        self._last_risk_day: Optional[str] = None
        self._strategy_started_at = ZERO
        self._last_account_equity = ZERO
        self._last_actual_position = ZERO
        self._last_execution_mid = ZERO
        self._last_order_book_update_id: Optional[int] = None
        self._last_order_book_seen_at: Optional[Decimal] = None
        self._neutralization_started_at: Optional[Decimal] = None
        self._neutralization_anchor_price = ZERO
        self._neutralization_maker_order_id: Optional[str] = None
        self._neutralization_escalated = False
        self._transition_history: List[dict] = []
        self._last_notification_key: Optional[str] = None
        self._last_risk_valuation_price = ZERO
        self._last_margin_critical = False
        self._last_liquidation_critical = False
        self._last_account_margin_ratio: Optional[Decimal] = None
        self._last_liquidation_price: Optional[Decimal] = None
        self._last_liquidation_distance: Optional[Decimal] = None

        self.market_data_provider.initialize_candles_feed(
            CandlesConfig(
                connector=config.candles_connector,
                trading_pair=config.candles_trading_pair,
                interval=config.candle_interval,
                max_records=self._analytics_history_records,
            )
        )
        self._restore_state()
        self._persist_ready = True

    @classmethod
    def init_markets(cls, config: AncientFinchV2Config):
        super().init_markets(config)

    def start(self, clock: Clock, timestamp: float) -> None:
        # StrategyV2Base.start starts every controller.  Ancient Finch must
        # never do that, so only the non-controller parts are initialized here.
        self._last_timestamp = timestamp
        if self._strategy_started_at == ZERO:
            self._strategy_started_at = Decimal(str(timestamp))
        self.apply_initial_setting()
        for controller in self.controllers.values():
            controller.stop()

    def apply_initial_setting(self):
        connector = self.connectors[self.config.execution_connector]
        if self.config.account_equity_source == "BINANCE_MARGIN_BALANCE":
            enable = getattr(connector, "enable_account_risk_telemetry", None)
            if not callable(enable):
                raise ValueError("Binance connector lacks risk telemetry; deploy the matching source/image")
            enable()
        if self.config.shadow_mode:
            return
        connector.set_position_mode(PositionMode.ONEWAY)
        connector.set_leverage(self.config.execution_trading_pair, self.config.leverage)

    def on_tick(self):
        try:
            self.update_executors_info()
            self._capture_due_markouts()
            self._supervisor_tick()
        except Exception as exc:
            _LOG.exception("Ancient Finch supervisor tick failed")
            self._force_halt(f"SUPERVISOR_EXCEPTION:{type(exc).__name__}")

    def create_actions_proposal(self):
        return []

    def stop_actions_proposal(self):
        return []

    def _supervisor_tick(self) -> None:
        if self._recovery_blocked:
            self._force_halt(self._recovery_reason)
            return
        if self._store.error is not None:
            self._force_halt("STATE_WRITE_FAILED")
            return
        self._resolve_pending_fees()
        if self._pending_fees:
            self._handle_data_failure(
                Decimal(str(self.current_timestamp)), "FEE_CONVERSION_PENDING", short_timeout=False
            )
            return
        self._discard_stale_preparations()
        now = Decimal(str(self.current_timestamp))
        connector = self.connectors[self.config.execution_connector]
        try:
            frame = self._closed_candles()
        except Exception:
            _LOG.warning("Candle source unavailable", exc_info=True)
            self._handle_data_failure(now, "CANDLE_SOURCE_UNAVAILABLE", short_timeout=False)
            return
        try:
            mid = self._execution_mid(connector)
        except Exception:
            _LOG.warning("Execution price unavailable", exc_info=True)
            self._handle_data_failure(now, "EXECUTION_PRICE_UNAVAILABLE", short_timeout=True)
            return
        try:
            actual_position = self._actual_signed_position(connector)
        except Exception:
            _LOG.warning("Binance position state unavailable", exc_info=True)
            self._handle_data_failure(now, "POSITION_STATE_UNAVAILABLE", short_timeout=True)
            return
        self._last_actual_position = actual_position
        self._last_execution_mid = mid
        try:
            account_equity = self._account_equity(connector)
            margin_critical, liquidation_critical, account_risk_telemetry_available = (
                self._account_risk_telemetry(connector, actual_position, mid)
            )
        except Exception:
            _LOG.warning("Binance account state unavailable", exc_info=True)
            self._handle_data_failure(
                now,
                "ACCOUNT_STATE_UNAVAILABLE",
                short_timeout=True,
                safe_to_neutralize=True,
            )
            return
        self._last_margin_critical = margin_critical
        self._last_liquidation_critical = liquidation_critical
        self._last_account_equity = account_equity
        self._reconcile_runtime_state(connector, actual_position)
        risk_valuation_price = self._risk_valuation_price(connector, mid)
        self._last_risk_valuation_price = risk_valuation_price
        self.net_guard.revalue_market(
            f"{self.config.execution_connector}:{self.config.execution_trading_pair}",
            risk_valuation_price,
            now,
            self.config.expected_open_fee_rate_override,
            self.config.expected_close_fee_rate_override,
        )

        current_risk_day = risk_day_identifier(now, self.config.risk_day_timezone)
        if current_risk_day != self._last_risk_day:
            self.ledger.start_risk_day(now)
            self._last_risk_day = current_risk_day

        ledger_snapshot = self.ledger.mark_to_market(mid)
        regime_metrics: Optional[RegimeMetrics] = None
        trend_metrics: Optional[TrendMetrics] = None
        bb_metrics: Optional[BollingerMetrics] = None
        if len(frame) >= self.config.required_warmup_candles:
            regime_metrics, trend_metrics, bb_metrics = self._update_analytics(frame)

        # Candles and execution use the same live Binance perpetual market.
        # Its synchronized mid-to-mid basis is zero. Comparing a current mid
        # with the last 5m close would measure price movement, not venue basis.
        basis = ZERO
        timestamps = frame["timestamp"].astype(int).tolist() if not frame.empty else []
        data_decision = self.data_guard.evaluate(
            DataHealthInput(
                market_timestamp=now,
                candle_timestamps=timestamps,
                expected_interval_seconds=interval_seconds(self.config.candle_interval),
                history_count=len(frame),
                required_warmup_candles=self.config.required_warmup_candles,
                execution_price=mid,
                execution_price_timestamp=self._execution_price_timestamp(connector),
                indicator_values=()
                if regime_metrics is None
                else (
                    regime_metrics.natr,
                    regime_metrics.vol_rank,
                    regime_metrics.vol_expansion,
                    trend_metrics.score,
                    bb_metrics.zscore,
                ),
                basis=basis,
                execution_connected=bool(connector.ready),
                candle_source_connected=bool(self.market_data_provider.ready),
                position_available=actual_position.is_finite(),
                balance_available=account_equity.is_finite(),
                strategy_equity=ledger_snapshot.strategy_equity_quote,
                account_equity=account_equity,
                fees_available=self._fees_available,
                order_reservations_reconciled=self._reservations_reconciled,
                strategy_ledger_reconciled=self._ledger_reconciled,
                account_risk_telemetry_available=account_risk_telemetry_available,
            )
        )
        self._last_data_decision = data_decision
        market_key = f"{self.config.execution_connector}:{self.config.execution_trading_pair}"
        accumulation_reservations = [
            reservation
            for reservation in self.net_guard.active_reservations
            if reservation.market_key == market_key and reservation.intent == OrderIntent.ACCUMULATION
        ]
        total_exposure = worst_case_total_exposure_quote(
            actual_position,
            risk_valuation_price,
            sum(
                (
                    reservation.reserved_quote
                    for reservation in accumulation_reservations
                    if reservation.side == OrderSide.BUY
                ),
                ZERO,
            ),
            sum(
                (
                    reservation.reserved_quote
                    for reservation in accumulation_reservations
                    if reservation.side == OrderSide.SELL
                ),
                ZERO,
            ),
        )
        self._last_risk_decision = self.risk_manager.evaluate(
            strategy=ledger_snapshot,
            raw_account_equity_quote=account_equity,
            cumulative_net_external_cash_flows_quote=sum(self.ledger.external_cash_flows.values(), ZERO),
            total_strategy_exposure_quote=total_exposure,
            consecutive_order_failures=self._consecutive_order_failures,
            margin_critical=margin_critical,
            liquidation_distance_critical=liquidation_critical,
        )

        grid_direction = self._confirmed_grid_direction()
        grid_capacity = False

        regime = self._last_regime.current if self._last_regime is not None else MarketRegime.MEDIUM
        state_context = TransitionContext(
            market_timestamp=now,
            market_regime=regime,
            data_state=data_decision.state,
            confirmed_trend=grid_direction,
            actual_signed_position_base=actual_position,
            active_entry_executors=self._active_executor_count(),
            old_domain_reservations_safe=self._old_reservations_safe(),
            inherited_inventory_compatible=self._inventory_compatible(grid_direction),
            grid_capacity_available=grid_capacity,
            hard_risk_halt=self._last_risk_decision.halt,
            hard_risk_reason=self._last_risk_decision.reason_code,
        )
        decision = self.state_machine.decide(state_context)
        self._last_state_decision = decision
        if decision.changed:
            _LOG.warning(
                "ancient_finch_transition previous=%s current=%s reason=%s policy=%s",
                decision.previous_state.value,
                decision.execution_state.value,
                decision.reason_code,
                decision.risk_policy_id.value,
            )
            transition = {
                "timestamp": str(now),
                "previous": decision.previous_state.value,
                "current": decision.execution_state.value,
                "reason": decision.reason_code,
                "risk_policy": decision.risk_policy_id.value,
            }
            self._transition_history.append(transition)
            self._transition_history = self._transition_history[-50:]
            self._notify_once(
                f"transition:{transition['timestamp']}:{transition['current']}",
                "Ancient Finch transition "
                f"{transition['previous']} -> {transition['current']}: {transition['reason']}",
            )
        self._apply_state_decision(decision, actual_position)
        self._revalidate_resting_orders(connector, actual_position, mid)
        self._update_pmm_controller(
            ledger_snapshot.strategy_equity_quote,
            regime_metrics,
            actual_position,
        )
        self._activate_owner(decision.execution_state)
        self._persist_state(frame)

    def _handle_data_failure(
        self,
        now: Decimal,
        reason: str,
        short_timeout: bool,
        safe_to_neutralize: bool = False,
    ) -> None:
        data_decision = self.data_guard.report_unavailable(now, reason, short_timeout)
        self._last_data_decision = data_decision
        decision = self.state_machine.decide(
            TransitionContext(
                market_timestamp=now,
                market_regime=self._last_regime.current if self._last_regime else MarketRegime.MEDIUM,
                data_state=data_decision.state,
                confirmed_trend=self._confirmed_grid_direction(),
                actual_signed_position_base=self._last_actual_position,
                hard_risk_halt=data_decision.state == DataGuardState.HALT,
                hard_risk_reason=data_decision.reason_code,
            )
        )
        self._last_state_decision = decision
        if decision.changed:
            _LOG.warning(
                "ancient_finch_transition previous=%s current=%s reason=%s policy=%s",
                decision.previous_state.value,
                decision.execution_state.value,
                decision.reason_code,
                decision.risk_policy_id.value,
            )
            transition = {
                "timestamp": str(now),
                "previous": decision.previous_state.value,
                "current": decision.execution_state.value,
                "reason": decision.reason_code,
                "risk_policy": decision.risk_policy_id.value,
            }
            self._transition_history.append(transition)
            self._transition_history = self._transition_history[-50:]
            self._notify_once(
                f"transition:{transition['timestamp']}:{transition['current']}",
                "Ancient Finch transition "
                f"{transition['previous']} -> {transition['current']}: {transition['reason']}",
            )
        if data_decision.state == DataGuardState.HALT:
            self._stop_controller(self.config.pmm_controller_id, keep_position=True)
            self._stop_controller(self.config.grid_controller_id, keep_position=True)
            if (
                safe_to_neutralize
                and self._last_execution_mid > ZERO
                and self._last_actual_position.is_finite()
                and abs(self._last_actual_position) > self.config.inventory_epsilon
            ):
                try:
                    self._neutralize(self._last_actual_position)
                except Exception:
                    _LOG.critical("Data-HALT neutralization placement failed", exc_info=True)
            self._notify_once(
                f"data-halt:{reason}",
                f"CRITICAL: Ancient Finch data failure reached HALT: {reason}; "
                f"safe_to_neutralize={safe_to_neutralize}",
            )
        else:
            self._apply_state_decision(decision, self._last_actual_position)
        self._activate_owner(decision.execution_state)
        self._persist_state(self._last_closed_candles)

    def _update_analytics(
        self,
        frame: pd.DataFrame,
    ) -> tuple[RegimeMetrics, TrendMetrics, BollingerMetrics]:
        """Cold-bootstrap or replay every unseen closed candle exactly once."""

        regime_state = self.regime_engine.export_state()
        last_processed = regime_state.get("last_processed_candle_ts")
        if last_processed is None or regime_state.get("last_decision") is None:
            return self._cold_initialize_analytics(frame)

        last_processed = int(last_processed)
        latest_ts = int(frame["timestamp"].iloc[-1])
        if latest_ts < last_processed:
            return self._rewarm_analytics(frame, "CHECKPOINT_AHEAD_OF_CANDLE_SOURCE")
        if latest_ts == last_processed:
            restored_decision = self.regime_engine.last_decision
            if restored_decision is None:
                return self._rewarm_analytics(frame, "CHECKPOINT_DECISION_MISSING")
            self._last_regime = restored_decision
            closes = frame["close"].tolist()
            self._last_trend = self.trend_engine.calculate(closes)
            self._last_trend.confirmed_direction = self.trend_engine.update_confirmation(
                self._last_trend.score,
                latest_ts,
            )
            self._last_bollinger = calculate_bollinger(
                closes,
                length=self.config.bb_length,
                std=self.config.bb_std,
                epsilon=self.config.bb_epsilon,
            )
            return self._last_regime.metrics, self._last_trend, self._last_bollinger

        context = self._indicator_context_cache
        expected_interval = interval_seconds(self.config.candle_interval)
        if not isinstance(context, dict) or int(context.get("as_of_candle_ts", -1)) != last_processed:
            return self._rewarm_analytics(frame, "INDICATOR_CONTEXT_NOT_ALIGNED")
        new_rows = frame.loc[frame["timestamp"].astype(int) > last_processed]
        expected_next = last_processed + expected_interval
        if new_rows.empty or int(new_rows["timestamp"].iloc[0]) != expected_next:
            return self._rewarm_analytics(frame, "INDICATOR_REPLAY_GAP")

        latest_regime: Optional[RegimeDecision] = None
        latest_trend: Optional[TrendMetrics] = None
        latest_bollinger: Optional[BollingerMetrics] = None
        mutable_context = dict(context)
        for _, row in new_rows.iterrows():
            candle_ts = int(row["timestamp"])
            if candle_ts != expected_next:
                return self._rewarm_analytics(frame, "INDICATOR_REPLAY_GAP")
            metrics, next_atr = incremental_regime_metrics(
                self.config,
                candle_ts=candle_ts,
                high=row["high"],
                low=row["low"],
                close=row["close"],
                previous_close=mutable_context["previous_close"],
                previous_wilder_atr=mutable_context["wilder_atr"],
                previous_natr_history=mutable_context["natr_history"],
            )
            latest_regime = self.regime_engine.update(metrics)
            closes = list(mutable_context["close_history"]) + [str(row["close"])]
            latest_trend = self.trend_engine.calculate(closes)
            latest_trend.confirmed_direction = self.trend_engine.update_confirmation(
                latest_trend.score,
                candle_ts,
            )
            latest_bollinger = calculate_bollinger(
                closes,
                length=self.config.bb_length,
                std=self.config.bb_std,
                epsilon=self.config.bb_epsilon,
            )
            natr_history = list(mutable_context["natr_history"]) + [str(metrics.natr)]
            required_natr = int(mutable_context["required_natr_history"])
            required_close = int(mutable_context["required_close_history"])
            mutable_context.update(
                {
                    "as_of_candle_ts": candle_ts,
                    "previous_close": str(row["close"]),
                    "wilder_atr": str(next_atr),
                    "natr_history": natr_history[-required_natr:],
                    "close_history": closes[-required_close:],
                }
            )
            expected_next += expected_interval

        if latest_regime is None or latest_trend is None or latest_bollinger is None:
            raise RegimeNotReady("no new candles were available for indicator replay")
        self._indicator_context_cache = mutable_context
        self._last_regime = latest_regime
        self._last_trend = latest_trend
        self._last_bollinger = latest_bollinger
        return latest_regime.metrics, latest_trend, latest_bollinger

    def _rewarm_analytics(
        self,
        frame: pd.DataFrame,
        reason: str,
    ) -> tuple[RegimeMetrics, TrendMetrics, BollingerMetrics]:
        """Discard a misaligned seed and gate ownership through WARMUP."""

        self._recovery_reason = reason
        self._last_state_decision = self.state_machine.force_rewarm(
            Decimal(str(self.current_timestamp)),
            reason,
        )
        _LOG.warning("ancient_finch_indicator_rewarm reason=%s", reason)
        return self._cold_initialize_analytics(frame)

    def _cold_initialize_analytics(
        self,
        frame: pd.DataFrame,
    ) -> tuple[RegimeMetrics, TrendMetrics, BollingerMetrics]:
        """Rebuild counters from all complete post-warmup metrics in memory."""

        self.regime_engine = RegimeEngine(self.config)
        self.trend_engine = TrendEngine(self.config)
        metrics_sequence: List[RegimeMetrics] = []
        latest_trend: Optional[TrendMetrics] = None
        start = self.config.required_warmup_candles - 1
        for position in range(start, len(frame)):
            prefix = frame.iloc[: position + 1]
            metrics = self.regime_engine.compute_metrics(prefix)
            metrics_sequence.append(metrics)
            latest_trend = self.trend_engine.calculate(prefix["close"].tolist())
            latest_trend.confirmed_direction = self.trend_engine.update_confirmation(
                latest_trend.score,
                metrics.candle_ts,
            )
        if latest_trend is None:
            raise RegimeNotReady("warmup did not produce trend metrics")
        latest_regime = self.regime_engine.initialize_from_warmup(metrics_sequence)
        latest_bollinger = calculate_bollinger(
            frame["close"].tolist(),
            length=self.config.bb_length,
            std=self.config.bb_std,
            epsilon=self.config.bb_epsilon,
        )
        self._indicator_context_cache = self._indicator_context(frame)
        self._last_regime = latest_regime
        self._last_trend = latest_trend
        self._last_bollinger = latest_bollinger
        return latest_regime.metrics, latest_trend, latest_bollinger

    @property
    def _fees_available(self) -> bool:
        if self._pending_fees:
            return False
        return (
            self.config.expected_open_fee_rate_override is not None
            and self.config.expected_close_fee_rate_override is not None
        )

    @property
    def _analytics_history_records(self) -> int:
        replay_tail = max(
            self.config.low_confirm_bars,
            self.config.high_confirm_bars,
            self.config.exit_confirm_bars,
            self.config.trend_confirm_bars,
            self.config.min_state_bars,
            2,
        )
        return self.config.required_warmup_candles + replay_tail

    def _closed_candles(self) -> pd.DataFrame:
        frame = self.market_data_provider.get_candles_df(
            connector_name=self.config.candles_connector,
            trading_pair=self.config.candles_trading_pair,
            interval=self.config.candle_interval,
            max_records=self._analytics_history_records,
        ).copy()
        required = {"timestamp", "open", "high", "low", "close"}
        if not required.issubset(frame.columns):
            return pd.DataFrame(columns=sorted(required))
        frame["timestamp"] = frame["timestamp"].map(normalize_timestamp)
        close_before = int(self.current_timestamp)
        interval = interval_seconds(self.config.candle_interval)
        frame = frame[frame["timestamp"] + interval <= close_before]
        frame = frame.sort_values("timestamp").drop_duplicates("timestamp", keep="last")
        self._last_closed_candles = frame
        return frame

    def _execution_mid(self, connector: ConnectorBase) -> Decimal:
        price = Decimal(str(connector.get_mid_price(self.config.execution_trading_pair)))
        if not price.is_finite() or price <= ZERO:
            raise ValueError("execution mid is unavailable")
        return price

    def _execution_price_timestamp(self, connector: ConnectorBase) -> Optional[Decimal]:
        """Return when the current Binance order-book sequence was observed.

        Binance depth update ids are sequence numbers, not epoch timestamps.
        Freshness is measured by remembering when the locally visible sequence
        last changed.
        """

        try:
            order_book = connector.get_order_book(self.config.execution_trading_pair)
            update_id = max(int(order_book.snapshot_uid), int(order_book.last_diff_uid))
            if update_id <= 0:
                return None
            if update_id != self._last_order_book_update_id:
                self._last_order_book_update_id = update_id
                self._last_order_book_seen_at = Decimal(str(self.current_timestamp))
            return self._last_order_book_seen_at
        except Exception:
            _LOG.warning("Unable to read exchange order-book timestamp", exc_info=True)
        return None

    def _actual_signed_position(self, connector: ConnectorBase) -> Decimal:
        positions = getattr(connector, "account_positions", None)
        if positions is None:
            raise ValueError("connector has no account_positions")
        signed = ZERO
        for position in positions.values():
            if position.trading_pair != self.config.execution_trading_pair:
                continue
            amount = Decimal(str(position.amount))
            if position.position_side == PositionSide.LONG:
                signed += abs(amount)
            elif position.position_side == PositionSide.SHORT:
                signed -= abs(amount)
            else:
                signed += amount
        return signed

    def _risk_valuation_price(
        self,
        connector: ConnectorBase,
        execution_mid: Decimal,
        proposed_order_price: Optional[Decimal] = None,
    ) -> Decimal:
        """Maximum of live mid, mark, and every resting/in-flight order price."""

        prices = [execution_mid]
        try:
            mark = Decimal(str(connector.get_funding_info(self.config.execution_trading_pair).mark_price))
            if mark.is_finite() and mark > ZERO:
                prices.append(mark)
        except Exception:
            _LOG.warning("Unable to read Binance mark price for risk valuation", exc_info=True)
        if proposed_order_price is not None and proposed_order_price.is_finite() and proposed_order_price > ZERO:
            prices.append(proposed_order_price)
        for order in self.get_active_orders(self.config.execution_connector):
            if order.trading_pair != self.config.execution_trading_pair:
                continue
            order_price = Decimal(str(getattr(order, "price", "NaN")))
            if order_price.is_finite() and order_price > ZERO:
                prices.append(order_price)
        prices.extend(
            reservation.order_price
            for reservation in self.net_guard.active_reservations
            if reservation.market_key
            == f"{self.config.execution_connector}:{self.config.execution_trading_pair}"
            and reservation.order_price.is_finite()
            and reservation.order_price > ZERO
        )
        return max(prices)

    def _guard_context(
        self,
        actual_signed_position_base: Decimal,
        risk_valuation_price: Decimal,
    ) -> GuardContext:
        strategy = self.ledger.mark_to_market(self._last_execution_mid or risk_valuation_price)
        trend = self._last_trend.score if self._last_trend is not None else ZERO
        _, minimum, maximum = self.config.signed_inventory_bounds(trend)
        grid_limit = calculate_grid_total_exposure_limit(
            strategy.strategy_equity_quote,
            self.config.max_grid_allocation_pct,
            self.config.max_strategy_exposure_pct,
            ZERO,
        )
        existing_grid_loss = ZERO
        if self._last_grid_geometry is not None:
            existing_grid_loss = sum(
                (
                    position_lot_risk_to_stop(
                        PositionLot(
                            side=(
                                GridDirection.LONG
                                if lot.side == LedgerSide.BUY
                                else GridDirection.SHORT
                            ),
                            amount_base=lot.amount_base,
                            cost_basis=lot.entry_price,
                            entry_fees_quote=lot.entry_fee_quote,
                            funding_pnl_quote=lot.funding_pnl_quote,
                        ),
                        self._last_grid_geometry.stop_exit_price,
                        self.config.expected_close_fee_rate_override,
                    )
                    for lot in self.ledger.open_lots
                ),
                ZERO,
            )
        grid_loss_capacity = max(
            ZERO,
            strategy.strategy_equity_quote * self.config.risk_per_grid_cycle
            - existing_grid_loss
            - self._grid_parent_remaining_loss_quote,
        )
        policy = AncientFinchStateMachine.policy_for(self.state_machine.current_state)
        return GuardContext(
            market_key=f"{self.config.execution_connector}:{self.config.execution_trading_pair}",
            execution_state=self.state_machine.current_state.value,
            risk_policy_id=policy.value,
            capacity_domain=self._capacity_domain,
            actual_signed_position_base=actual_signed_position_base,
            risk_valuation_price=risk_valuation_price,
            total_allocation_quote=strategy.strategy_equity_quote * self.config.max_pmm_allocation_pct,
            min_position_pct=minimum,
            max_position_pct=maximum,
            max_abs_position_pct=self.config.max_abs_position_pct,
            grid_total_exposure_limit_quote=grid_limit,
            max_strategy_exposure_quote=strategy.strategy_equity_quote * self.config.max_strategy_exposure_pct,
            grid_loss_capacity_quote=grid_loss_capacity,
            inventory_epsilon=self.config.inventory_epsilon,
        )

    def _revalidate_resting_orders(
        self,
        connector: ConnectorBase,
        actual_signed_position_base: Decimal,
        execution_mid: Decimal,
    ) -> None:
        """Revalue and cancel every reservation invalidated by current state."""

        with self._placement_lock:
            valuation = self._risk_valuation_price(connector, execution_mid)
            market_key = f"{self.config.execution_connector}:{self.config.execution_trading_pair}"
            now = Decimal(str(self.current_timestamp))
            self.net_guard.revalue_market(
                market_key,
                valuation,
                now,
                self.config.expected_open_fee_rate_override,
                self.config.expected_close_fee_rate_override,
            )
            invalid = self.net_guard.invalidate_unsafe(
                self._guard_context(actual_signed_position_base, valuation),
                now,
            )
            for reservation in invalid:
                if reservation.client_order_id:
                    self.cancel(
                        self.config.execution_connector,
                        self.config.execution_trading_pair,
                        reservation.client_order_id,
                    )

    def _account_equity(self, connector: ConnectorBase) -> Decimal:
        if self.config.account_equity_source == "BINANCE_MARGIN_BALANCE":
            age = getattr(connector, "account_risk_snapshot_age", float("inf"))
            if age > self.config.execution_price_stale_seconds:
                raise ValueError("Binance account risk snapshot is unavailable or stale")
        equity_snapshot = (
            getattr(connector, "account_margin_balance", None)
            if self.config.account_equity_source != "CONNECTOR_BALANCE" else None
        )
        if equity_snapshot is None and self.config.account_equity_source != "BINANCE_MARGIN_BALANCE":
            quote_asset = self.config.execution_trading_pair.split("-")[-1]
            get_balance = getattr(connector, "get_balance", None)
            if callable(get_balance):
                balance = Decimal(str(get_balance(quote_asset)))
                unrealized = ZERO
                positions = getattr(connector, "account_positions", None) or {}
                for pos in positions.values():
                    if str(getattr(pos, "trading_pair", "")).endswith(f"-{quote_asset}"):
                        upnl = getattr(pos, "unrealized_pnl", ZERO)
                        if upnl is not None:
                            unrealized += Decimal(str(upnl))
                equity_snapshot = balance + unrealized
        if equity_snapshot is None:
            raise ValueError("Account margin/equity balance snapshot is unavailable")
        equity = Decimal(str(equity_snapshot))
        if not equity.is_finite() or equity <= ZERO:
            raise ValueError("account equity is unavailable")
        return equity

    def _account_risk_telemetry(
        self,
        connector: ConnectorBase,
        actual_signed_position_base: Decimal,
        execution_mid: Decimal,
    ) -> tuple[bool, bool, bool]:
        """Return margin-critical, liquidation-critical, telemetry-available."""

        margin_ratio = getattr(connector, "account_margin_ratio", None)
        if margin_ratio is None:
            self._last_account_margin_ratio = None
            self._last_liquidation_price = None
            self._last_liquidation_distance = None
            return False, False, False
        margin_ratio = Decimal(str(margin_ratio))
        if not margin_ratio.is_finite() or margin_ratio < ZERO:
            self._last_account_margin_ratio = None
            self._last_liquidation_price = None
            self._last_liquidation_distance = None
            return False, False, False
        self._last_account_margin_ratio = margin_ratio
        margin_critical = bool(getattr(connector, "margin_call_active", False)) or (
            margin_ratio >= self.config.account_margin_ratio_critical
        )
        if abs(actual_signed_position_base) <= self.config.inventory_epsilon:
            self._last_liquidation_price = None
            self._last_liquidation_distance = None
            return margin_critical, False, True
        getter = getattr(connector, "get_position_liquidation_price", None)
        if not callable(getter):
            self._last_liquidation_price = None
            self._last_liquidation_distance = None
            return margin_critical, False, False
        liquidation_price = getter(self.config.execution_trading_pair)
        if liquidation_price is None:
            self._last_liquidation_price = None
            self._last_liquidation_distance = None
            return margin_critical, False, False
        liquidation_price = Decimal(str(liquidation_price))
        try:
            mark_price = Decimal(
                str(connector.get_funding_info(self.config.execution_trading_pair).mark_price)
            )
        except Exception:
            mark_price = execution_mid
        if (
            not liquidation_price.is_finite()
            or liquidation_price <= ZERO
            or not mark_price.is_finite()
            or mark_price <= ZERO
        ):
            self._last_liquidation_price = None
            self._last_liquidation_distance = None
            return margin_critical, False, False
        if actual_signed_position_base > ZERO:
            distance = (mark_price - liquidation_price) / mark_price
        else:
            distance = (liquidation_price - mark_price) / mark_price
        self._last_liquidation_price = liquidation_price
        self._last_liquidation_distance = distance
        return (
            margin_critical,
            distance <= self.config.liquidation_distance_critical_pct,
            True,
        )

    def _confirmed_grid_direction(self) -> Optional[GridDirection]:
        if self._last_trend is None:
            return None
        if self._last_trend.confirmed_direction == TrendDirection.LONG:
            return GridDirection.LONG
        if self._last_trend.confirmed_direction == TrendDirection.SHORT:
            return GridDirection.SHORT
        return None

    def _update_pmm_controller(
        self,
        strategy_equity: Decimal,
        metrics: Optional[RegimeMetrics],
        actual_signed_position_base: Decimal,
    ) -> None:
        controller = self.controllers.get(self.config.pmm_controller_id)
        if controller is None or metrics is None or not self._fees_available:
            return
        base_spread = max(
            self.config.expected_open_fee_rate_override
            + self.config.expected_close_fee_rate_override
            + self.config.execution_edge_buffer,
            self.config.natr_spread_fraction * metrics.natr,
        )
        buy_markout = self.markout.multipliers(FillSide.BUY)
        sell_markout = self.markout.multipliers(FillSide.SELL)
        trend_score = self._last_trend.score if self._last_trend is not None else ZERO
        buy_cooldown = int(
            (Decimal(self.config.buy_cooldown_time) * buy_markout.cooldown).to_integral_value(
                rounding=ROUND_CEILING
            )
        )
        sell_cooldown = int(
            (Decimal(self.config.sell_cooldown_time) * sell_markout.cooldown).to_integral_value(
                rounding=ROUND_CEILING
            )
        )
        economic_breakeven = self.inventory_guard.economic_breakeven(
            self.config.expected_close_fee_rate_override + self.config.min_exit_edge
        )
        updates = {
            "connector_name": self.config.execution_connector,
            "trading_pair": self.config.execution_trading_pair,
            "total_amount_quote": strategy_equity * self.config.max_pmm_allocation_pct,
            "portfolio_allocation": Decimal("1"),
            "inventory_mode": self.config.inventory_mode.value,
            "neutral_position_pct": self.config.neutral_position_pct,
            "max_inventory_shift": self.config.max_inventory_shift,
            "inventory_band_width": self.config.inventory_band_width,
            "max_abs_position_pct": self.config.max_abs_position_pct,
            "min_skew": self.config.min_skew,
            "trend_score": trend_score,
            "buy_spreads": [float(base_spread * value) for value in self.config.buy_spread_multipliers],
            "sell_spreads": [float(base_spread * value) for value in self.config.sell_spread_multipliers],
            "buy_amounts_pct": list(self.config.buy_amounts_pct),
            "sell_amounts_pct": list(self.config.sell_amounts_pct),
            "executor_refresh_time": self.config.executor_refresh_time,
            "buy_cooldown_time": buy_cooldown,
            "sell_cooldown_time": sell_cooldown,
            "buy_position_effectivization_time": self.config.buy_position_effectivization_time,
            "sell_position_effectivization_time": self.config.sell_position_effectivization_time,
            "max_active_executors_by_level": self.config.max_active_executors_by_level,
            "leverage": self.config.leverage,
            "position_mode": PositionMode.ONEWAY,
            "markout_buy_spread_multiplier": buy_markout.spread,
            "markout_sell_spread_multiplier": sell_markout.spread,
            "markout_buy_size_multiplier": buy_markout.size,
            "markout_sell_size_multiplier": sell_markout.size,
            "authoritative_signed_position_base": actual_signed_position_base,
            "authoritative_breakeven_price": economic_breakeven,
            "authoritative_inventory_lots": [lot.to_dict() for lot in self.inventory_guard.lots],
            "expected_exit_fee_rate": self.config.expected_close_fee_rate_override,
            "min_exit_edge": self.config.min_exit_edge,
            "position_profit_protection": self.config.position_profit_protection,
        }
        values = {name: getattr(controller.config, name) for name in type(controller.config).model_fields}
        values.update(updates)
        controller.config = type(controller.config).model_validate(values)

    def _apply_state_decision(self, decision: StateDecision, actual_position: Decimal) -> None:
        if decision.execution_state not in {
            ExecutionState.HIGH_GRID_LONG,
            ExecutionState.HIGH_GRID_SHORT,
        }:
            controller = self.controllers.get(self.config.grid_controller_id)
            if controller is not None:
                controller.config.risk_approved = False
            self._grid_parent_remaining_loss_quote = ZERO
            self._grid_approval_id = None
            self._grid_approval_created_at = None
        if decision.cancel_entries:
            # Executor shutdown only cancels its own orders. The supervisor is
            # the sole owner of position reduction so maker-first, slippage and
            # zero-crossing guards cannot be bypassed by executor close logic.
            self._stop_controller(self.config.pmm_controller_id, keep_position=True)
            self._stop_controller(self.config.grid_controller_id, keep_position=True)
        safe_target = decision.execution_state in {ExecutionState.MEDIUM_SAFE, ExecutionState.HIGH_SAFE} or (
            decision.execution_state == ExecutionState.TRANSITION
            and decision.target_state in {ExecutionState.MEDIUM_SAFE, ExecutionState.HIGH_SAFE}
        )
        policy_neutralize = safe_target and self.config.medium_position_policy in {
            MediumPositionPolicy.REDUCE_TO_ZERO,
            MediumPositionPolicy.FORCE_CLOSE,
        }
        neutral_reduction = ZERO
        if (
            safe_target
            and self.config.medium_position_policy == MediumPositionPolicy.REDUCE_TO_NEUTRAL
            and self._last_execution_mid > ZERO
        ):
            neutral_target_base = (
                self.config.neutral_position_pct
                * self.ledger.strategy_equity_quote
                * self.config.max_pmm_allocation_pct
                / self._last_execution_mid
            )
            neutral_reduction = reduction_to_neutral_base(
                actual_position,
                neutral_target_base,
                self.config.inventory_epsilon,
            )
        profitable_reduce = False
        if (
            safe_target
            and self.config.medium_position_policy == MediumPositionPolicy.HOLD_OR_REDUCE
            and abs(actual_position) > self.config.inventory_epsilon
        ):
            side = OrderSide.SELL if actual_position > ZERO else OrderSide.BUY
            profitable_reduce = self._profitable_pmm_reduction(
                side,
                abs(actual_position),
                self._last_execution_mid,
            )
        if neutral_reduction > self.config.inventory_epsilon:
            self._neutralize(actual_position, neutral_reduction)
        elif decision.neutralize or policy_neutralize:
            self._neutralize(actual_position, allow_taker_escalation=True)
        elif profitable_reduce:
            self._neutralize(actual_position, allow_taker_escalation=False, enforce_breakeven=True)

    def _activate_owner(self, state: ExecutionState) -> None:
        desired = None
        if not self.config.shadow_mode:
            if state == ExecutionState.LOW_PMM:
                desired = self.config.pmm_controller_id
            elif state in {ExecutionState.HIGH_GRID_LONG, ExecutionState.HIGH_GRID_SHORT}:
                desired = self.config.grid_controller_id
        for controller_id in tuple(self.controllers):
            if controller_id == desired:
                self._ensure_controller_running(controller_id)
            else:
                self._stop_controller(controller_id, keep_position=True)

    def _ensure_controller_running(self, controller_id: str) -> None:
        controller = self.controllers[controller_id]
        if controller.status == RunnableStatus.TERMINATED:
            config = controller.config.model_copy(deep=True)
            controller = config.get_controller_class()(config, self.market_data_provider, self.actions_queue)
            controller.executors_info = self.get_executors_by_controller(controller_id)
            controller.positions_held = self.get_positions_by_controller(controller_id)
            self.controllers[controller_id] = controller
            controller.initialize_candles()
        if controller.status == RunnableStatus.NOT_STARTED:
            controller.start()

    def _stop_controller(self, controller_id: str, keep_position: bool) -> None:
        controller = self.controllers.get(controller_id)
        if controller is not None and controller.status == RunnableStatus.RUNNING:
            controller.stop()
        for executor in self.get_executors_by_controller(controller_id):
            if executor.is_active:
                self.executor_orchestrator.execute_action(
                    StopExecutorAction(
                        controller_id=controller_id,
                        executor_id=executor.id,
                        keep_position=keep_position,
                    )
                )

    def _active_executor_count(self, controller_id: Optional[str] = None) -> int:
        executors = (
            self.get_executors_by_controller(controller_id)
            if controller_id is not None
            else self.get_all_executors()
        )
        return sum(1 for executor in executors if executor.is_active)

    def _old_reservations_safe(self) -> bool:
        return not any(
            item.intent == OrderIntent.ACCUMULATION for item in self.net_guard.active_reservations
        )

    def _inventory_compatible(self, direction: Optional[GridDirection]) -> bool:
        if direction is None or not self.ledger.open_lots:
            return True
        signed = self.ledger.signed_position_base
        return (direction == GridDirection.LONG and signed >= ZERO) or (
            direction == GridDirection.SHORT and signed <= ZERO
        )

    def _neutralize(
        self,
        actual_position: Decimal,
        requested_base: Optional[Decimal] = None,
        allow_taker_escalation: bool = True,
        enforce_breakeven: bool = False,
    ) -> None:
        if self.config.shadow_mode or self._recovery_blocked or self._store.error is not None:
            return
        if self._pending_fees or not self._ledger_reconciled:
            return
        try:
            signature = getattr(self, "_neutralization_pending_signature", None)
            if signature in self._prepared_orders:
                if abs(actual_position) <= self.config.inventory_epsilon:
                    self._release_preparation(signature)
                    self._reset_neutralization()
                    return
                side, order_type, amount, price, action = signature
                order_id = self._guarded_order(
                    side, self.config.execution_connector, self.config.execution_trading_pair,
                    Decimal(amount), order_type, Decimal(price), action,
                )
                self._neutralization_pending_signature = None
                if order_type == OrderType.LIMIT_MAKER:
                    self._neutralization_maker_order_id = order_id
                    self._neutralization_started_at = Decimal(str(self.current_timestamp))
                return
            self._neutralization_pending_signature = None
            self._neutralize_ready(actual_position, requested_base, allow_taker_escalation, enforce_breakeven)
        except OrderSubmissionPending as pending:
            # Retry through the same guarded boundary on the next supervisor tick.
            self._neutralization_pending_signature = next(
                signature for signature, prepared in self._prepared_orders.items() if prepared[1] is pending.ready
            )

    def _neutralize_ready(
        self, actual_position, requested_base, allow_taker_escalation, enforce_breakeven
    ) -> None:
        with self._placement_lock:
            if abs(actual_position) <= self.config.inventory_epsilon:
                self._reset_neutralization()
                return
            connector = self.connectors[self.config.execution_connector]
            now = Decimal(str(self.current_timestamp))
            mid = self._execution_mid(connector)
            side = OrderSide.SELL if actual_position > ZERO else OrderSide.BUY
            available = self.net_guard.available_reduction_base(
                market_key=f"{self.config.execution_connector}:{self.config.execution_trading_pair}",
                side=side,
                actual_signed_position_base=actual_position,
                inventory_epsilon=self.config.inventory_epsilon,
            )
            desired = abs(actual_position) if requested_base is None else min(abs(actual_position), requested_base)
            amount = min(desired, available)
            if self._neutralization_started_at is None:
                self._neutralization_started_at = now
                self._neutralization_anchor_price = mid
                self._neutralization_escalated = False
                maker_price = Decimal(
                    str(
                        connector.get_price(
                            self.config.execution_trading_pair,
                            is_buy=side == OrderSide.SELL,
                        )
                    )
                )
                if enforce_breakeven:
                    breakeven = self.inventory_guard.economic_breakeven(
                        self.config.expected_close_fee_rate_override + self.config.min_exit_edge
                    )
                    if breakeven is not None:
                        maker_price = (
                            max(maker_price, breakeven)
                            if side == OrderSide.SELL
                            else min(maker_price, breakeven)
                        )
                if amount <= self.config.inventory_epsilon:
                    return
                self._neutralization_maker_order_id = self._place_reduction_order(
                    side,
                    amount,
                    OrderType.LIMIT_MAKER,
                    maker_price,
                )
                return

            elapsed = now - self._neutralization_started_at
            if elapsed < Decimal(self.config.maker_close_grace_period):
                return

            if not allow_taker_escalation:
                return

            reduction_reservations = [
                reservation
                for reservation in self.net_guard.active_reservations
                if reservation.market_key
                == f"{self.config.execution_connector}:{self.config.execution_trading_pair}"
                and reservation.intent == OrderIntent.REDUCTION
            ]
            if not self._neutralization_escalated:
                self._neutralization_escalated = True
                for reservation in reduction_reservations:
                    if reservation.client_order_id:
                        self.cancel(
                            self.config.execution_connector,
                            self.config.execution_trading_pair,
                            reservation.client_order_id,
                        )
                return
            if reduction_reservations or amount <= self.config.inventory_epsilon:
                return

            taker_price = Decimal(
                str(
                    connector.get_price(
                        self.config.execution_trading_pair,
                        is_buy=side == OrderSide.BUY,
                    )
                )
            )
            slippage_ok = emergency_close_slippage_ok(
                side.value,
                self._neutralization_anchor_price,
                taker_price,
                self.config.stop_slippage_buffer,
            )
            if not slippage_ok:
                _LOG.critical(
                    "Emergency close blocked by slippage cap side=%s anchor=%s taker=%s cap=%s",
                    side.value,
                    self._neutralization_anchor_price,
                    taker_price,
                    self.config.stop_slippage_buffer,
                )
                self._notify_once(
                    f"emergency-slippage:{side.value}:{self._neutralization_started_at}",
                    "CRITICAL: Ancient Finch emergency close is blocked by the slippage cap "
                    f"({side.value}, anchor={self._neutralization_anchor_price}, executable={taker_price})",
                )
                return
            try:
                self._place_reduction_order(side, amount, OrderType.MARKET)
            except RuntimeError as exc:
                # An asynchronous fill may consume the last capacity between
                # the reconciled snapshot and placement revalidation. That is
                # a safe no-op, not a supervisor failure or a reason to add a
                # second close order.
                if str(exc).startswith("order rejected by net-position guard:"):
                    _LOG.warning("neutralization already fully reserved: %s", exc)
                    return
                raise

    def _place_reduction_order(
        self,
        side: OrderSide,
        amount: Decimal,
        order_type: OrderType,
        price: Decimal = Decimal("NaN"),
    ) -> str:
        method = self.sell if side == OrderSide.SELL else self.buy
        return method(
            self.config.execution_connector,
            self.config.execution_trading_pair,
            amount,
            order_type,
            price,
            position_action=PositionAction.CLOSE,
        )

    def _reset_neutralization(self) -> None:
        self._neutralization_pending_signature = None
        self._neutralization_started_at = None
        self._neutralization_anchor_price = ZERO
        self._neutralization_maker_order_id = None
        self._neutralization_escalated = False

    def buy(
        self,
        connector_name: str,
        trading_pair: str,
        amount: Decimal,
        order_type: OrderType,
        price=Decimal("NaN"),
        position_action=PositionAction.OPEN,
    ) -> str:
        return self._guarded_order(
            OrderSide.BUY,
            connector_name,
            trading_pair,
            amount,
            order_type,
            price,
            position_action,
        )

    def sell(
        self,
        connector_name: str,
        trading_pair: str,
        amount: Decimal,
        order_type: OrderType,
        price=Decimal("NaN"),
        position_action=PositionAction.OPEN,
    ) -> str:
        return self._guarded_order(
            OrderSide.SELL,
            connector_name,
            trading_pair,
            amount,
            order_type,
            price,
            position_action,
        )

    def _guarded_order(
        self, side: OrderSide, connector_name: str, trading_pair: str, amount: Decimal,
        order_type: OrderType, price: Decimal, position_action: PositionAction,
    ) -> str:
        if self.config.shadow_mode:
            raise RuntimeError("Order submission is disabled in shadow_mode")
        if getattr(self, "_is_stop_triggered", False):
            raise RuntimeError("Order submission is disabled during shutdown")
        if self._recovery_blocked or self._store.error is not None:
            raise RuntimeError("Order submission is disabled until state storage is safe")
        if connector_name != self.config.execution_connector or trading_pair != self.config.execution_trading_pair:
            raise RuntimeError("Order outside the exclusive strategy market")
        with self._placement_lock:
            connector = self.connectors[connector_name]
            actual = self._actual_signed_position(connector)
            if (
                not self._ledger_reconciled or self._pending_fees
                or abs(actual - self.ledger.signed_position_base) > self.config.inventory_epsilon
            ):
                self._ledger_reconciled = False
                raise RuntimeError("Order submission awaits position/fee reconciliation")
            if not self._reservations_reconciled:
                raise RuntimeError("Order submission awaits order reconciliation")
            mid = self._execution_mid(connector)
            self._last_execution_mid = mid
            raw_price = Decimal(str(price))
            signature = (side, order_type, str(amount), str(raw_price), position_action)
            prepared = self._prepared_orders.get(signature)
            valuation = self._risk_valuation_price(connector, mid, raw_price)
            context = self._guard_context(actual, valuation)
            state = self.state_machine.current_state
            is_reduction = (side == OrderSide.SELL and actual > self.config.inventory_epsilon) or (
                side == OrderSide.BUY and actual < -self.config.inventory_epsilon
            )
            if self.config.account_equity_source == "BINANCE_MARGIN_BALANCE":
                if getattr(connector, "account_risk_snapshot_age", float("inf")) > self.config.execution_price_stale_seconds:
                    raise RuntimeError("Order submission awaits fresh Binance risk telemetry")
                ratio = getattr(connector, "account_margin_ratio", None)
                if ratio is None or not Decimal(str(ratio)).is_finite():
                    raise RuntimeError("Order submission awaits Binance margin ratio")
                if not is_reduction and (
                    getattr(connector, "margin_call_active", False)
                    or Decimal(str(ratio)) >= self.config.account_margin_ratio_critical
                ):
                    raise RuntimeError("Accumulation disabled by account margin risk")
            if not is_reduction and state != ExecutionState.LOW_PMM:
                raise RuntimeError("Accumulation is disabled outside LOW_PMM")
            if is_reduction and order_type == OrderType.MARKET:
                anchor = self._neutralization_anchor_price
                executable_price = Decimal(str(connector.get_price(trading_pair, is_buy=side == OrderSide.BUY)))
                if anchor <= ZERO or not emergency_close_slippage_ok(
                    side.value, anchor, executable_price, self.config.stop_slippage_buffer
                ):
                    raise RuntimeError("Emergency market close exceeds slippage cap")
            if prepared is not None:
                reservation, ready, prepared_position, prepared_state, _ = prepared
                if not ready.done():
                    raise OrderSubmissionPending(ready)
                ready.result()
                if (
                    reservation.lifecycle_state != ReservationState.PROVISIONAL
                    or actual != prepared_position or state != prepared_state
                    or reservation.remaining_base > self.net_guard.submission_capacity(
                        context, side, reservation.reservation_id
                    )
                ):
                    self._release_preparation(signature)
                    raise RuntimeError("Prepared order invalidated by a position/policy change")
                final_amount, order_price = reservation.remaining_base, reservation.order_price
                rule = connector.trading_rules[trading_pair]
                if (
                    connector.quantize_order_amount(trading_pair, final_amount) != final_amount
                    or final_amount < rule.min_order_size
                    or final_amount * order_price < max(rule.min_notional_size, rule.min_order_value)
                    or (order_type.is_limit_type() and connector.quantize_order_price(trading_pair, order_price) != order_price)
                ):
                    self._release_preparation(signature)
                    raise RuntimeError("Trading rules changed while preparing order")
            else:
                rule = connector.trading_rules[trading_pair]
                capacity = self.net_guard.submission_capacity(context, side)
                final_amount = connector.quantize_order_amount(trading_pair, min(Decimal(str(amount)), capacity))
                order_price = raw_price
                if order_type.is_limit_type():
                    if not order_price.is_finite() or order_price <= ZERO:
                        raise RuntimeError("Limit order requires a valid price")
                    protect = is_reduction and self.config.position_profit_protection and state == ExecutionState.LOW_PMM
                    if protect:
                        self._sync_inventory_guard(actual)
                        threshold = self.inventory_guard.economic_breakeven(
                            self.config.expected_close_fee_rate_override + self.config.min_exit_edge,
                            requested_base=final_amount,
                        )
                        if threshold is None:
                            raise RuntimeError("FIFO cost basis is unavailable")
                        order_price = max(order_price, threshold) if side == OrderSide.SELL else min(order_price, threshold)
                        tick = connector.get_order_price_quantum(trading_pair, order_price)
                        rounding = ROUND_CEILING if side == OrderSide.SELL else ROUND_FLOOR
                        order_price = (order_price / tick).to_integral_value(rounding=rounding) * tick
                    order_price = connector.quantize_order_price(trading_pair, order_price)
                else:
                    order_price = valuation
                if final_amount <= ZERO:
                    raise RuntimeError("order rejected by net-position guard: NO_CAPACITY")
                if is_reduction and state == ExecutionState.LOW_PMM and self.config.position_profit_protection:
                    if not order_type.is_limit_type() or not self._profitable_pmm_reduction(side, final_amount, order_price):
                        raise RuntimeError("PMM reduction rejected by economic profit protection")
                decision = self.net_guard.reserve(
                    context=context, side=side, requested_base=final_amount,
                    amount_increment=rule.min_base_amount_increment,
                    minimum_amount_base=rule.min_order_size,
                    minimum_notional_quote=max(rule.min_notional_size, rule.min_order_value),
                    order_price=order_price, controller_id=self._active_controller_id,
                    expected_open_fee_rate=self.config.expected_open_fee_rate_override,
                    expected_close_fee_rate=self.config.expected_close_fee_rate_override,
                    now=Decimal(str(self.current_timestamp)),
                )
                if not decision.allowed or decision.reservation is None:
                    raise RuntimeError(f"order rejected by net-position guard: {decision.reason_code}")
                reservation = decision.reservation
                # reserve() has already enqueued the snapshot via its persistence callback.
                ready = self._last_persist_future
                self._prepared_orders[signature] = (
                    reservation, ready, actual, state, Decimal(str(self.current_timestamp))
                )
                raise OrderSubmissionPending(ready)
            if is_reduction and state == ExecutionState.LOW_PMM and self.config.position_profit_protection:
                if not self._profitable_pmm_reduction(side, final_amount, order_price):
                    self._release_preparation(signature)
                    raise RuntimeError("Prepared reduction is no longer profitable")
            try:
                method = StrategyV2Base.buy if side == OrderSide.BUY else StrategyV2Base.sell
                order_id = method(
                    self, connector_name, trading_pair, final_amount, order_type,
                    order_price if order_type.is_limit_type() else price,
                    PositionAction.CLOSE if is_reduction else PositionAction.OPEN,
                )
            except Exception:
                self._release_preparation(signature)
                raise
            self._prepared_orders.pop(signature)
            self.net_guard.bind_order(reservation.reservation_id, order_id, now=Decimal(str(self.current_timestamp)))
            return order_id

    def _release_preparation(self, signature) -> None:
        prepared = self._prepared_orders.pop(signature, None)
        if prepared is not None:
            reservation = prepared[0]
            if reservation.client_order_id is None:
                self.net_guard.reject(reservation.reservation_id, f"unsent:{uuid.uuid4()}",
                                      Decimal(str(self.current_timestamp)))

    def _discard_stale_preparations(self) -> None:
        now = Decimal(str(self.current_timestamp))
        for signature, (_, _, position, state, created_at) in list(self._prepared_orders.items()):
            if (
                now - created_at > Decimal("5") or self.config.shadow_mode
                or position != self.ledger.signed_position_base or state != self.state_machine.current_state
            ):
                self._release_preparation(signature)

    def _state_write_done(self, future) -> None:
        if not future.cancelled() and future.exception() is not None:
            _LOG.critical("State persistence failed; order submission disabled: %s", future.exception())
            self._force_halt("STATE_WRITE_FAILED")

    async def on_stop(self):
        # Stop executors without letting independent TP/market-close logic own inventory.
        for controller_id in tuple(self.controllers):
            self._stop_controller(controller_id, keep_position=True)
        for signature in list(self._prepared_orders):
            self._release_preparation(signature)
        await super().on_stop()
        self._persist_state(self._last_closed_candles)
        await self._store.flush()

    @property
    def _capacity_domain(self) -> str:
        if self.state_machine.current_state == ExecutionState.LOW_PMM:
            return "PMM_SIGNED"
        if self.state_machine.current_state == ExecutionState.HIGH_GRID_LONG:
            return "GRID_LONG"
        if self.state_machine.current_state == ExecutionState.HIGH_GRID_SHORT:
            return "GRID_SHORT"
        return "REDUCTION_ONLY"

    @property
    def _active_controller_id(self) -> Optional[str]:
        if self.state_machine.current_state == ExecutionState.LOW_PMM:
            return self.config.pmm_controller_id
        if self.state_machine.current_state in {ExecutionState.HIGH_GRID_LONG, ExecutionState.HIGH_GRID_SHORT}:
            return self.config.grid_controller_id
        return None

    def cancel(self, connector_name: str, trading_pair: str, order_id: str):
        if self.config.shadow_mode:
            return
        with self._placement_lock:
            for reservation in self.net_guard.reservations_for_order(order_id):
                self.net_guard.request_cancel(reservation.reservation_id, Decimal(str(self.current_timestamp)))
            return StrategyV2Base.cancel(self, connector_name, trading_pair, order_id)

    def did_fill_order(self, event: OrderFilledEvent):
        if event.trading_pair != self.config.execution_trading_pair:
            return
        with self._placement_lock:
            event_id = event.exchange_trade_id or f"{event.order_id}:{event.timestamp}:{event.amount}"
            duplicate_fill = event_id in self.ledger.processed_fill_ids
            reservations = self.net_guard.reservations_for_order(event.order_id)
            self._attribute_order_reservations(event.order_id, reservations)
            for reservation in reservations:
                self.net_guard.apply_fill(
                    reservation.reservation_id,
                    event_id,
                    Decimal(str(event.amount)),
                    Decimal(str(event.timestamp)),
                )
            fee = ZERO if duplicate_fill else self._event_fee_quote(event)
            side = LedgerSide.BUY if event.trade_type == TradeType.BUY else LedgerSide.SELL
            self.ledger.record_fill(
                fill_id=event_id,
                side=side,
                amount_base=Decimal(str(event.amount)),
                price=Decimal(str(event.price)),
                fee_quote=fee if fee is not None else ZERO,
                controller_id=reservations[0].controller_id if reservations else self._active_controller_id,
                executor_id=reservations[0].executor_id if reservations else None,
            )
            if not duplicate_fill and event.order_type == OrderType.LIMIT_MAKER:
                self.markout.add_fill(
                    event_id,
                    reservations[0].executor_id or "" if reservations else "",
                    FillSide.BUY if event.trade_type == TradeType.BUY else FillSide.SELL,
                    Decimal(str(event.price)),
                    Decimal(str(event.amount)),
                    Decimal(str(event.timestamp)),
                )
            connector = self.connectors[self.config.execution_connector]
            # The FIFO ledger includes this fill exactly once, regardless of whether
            # ACCOUNT_UPDATE arrived before or after ORDER_TRADE_UPDATE.
            actual_after_fill = self.ledger.signed_position_base
            self._last_actual_position = actual_after_fill
            # ORDER_TRADE_UPDATE may arrive before ACCOUNT_UPDATE. Never free capacity
            # against an older connector position; only reconciliation reopens placement.
            self._ledger_reconciled = False
            try:
                mid = self._execution_mid(connector)
            except Exception:
                _LOG.warning("Execution price unavailable after fill", exc_info=True)
                self._handle_data_failure(
                    Decimal(str(self.current_timestamp)),
                    "EXECUTION_PRICE_UNAVAILABLE_AFTER_FILL",
                    short_timeout=True,
                )
                return
            self._last_execution_mid = mid
            self._revalidate_resting_orders(connector, actual_after_fill, mid)
            self._consecutive_order_failures = 0
            self._persist_state(self._last_closed_candles)

    def did_cancel_order(self, event: OrderCancelledEvent):
        self._terminal_order(event.order_id, f"cancel:{event.timestamp}:{event.order_id}", event.timestamp)

    def did_expire_order(self, event: OrderExpiredEvent):
        self._terminal_order(event.order_id, f"expire:{event.timestamp}:{event.order_id}", event.timestamp)

    def did_fail_order(self, event: MarketOrderFailureEvent):
        self._consecutive_order_failures += 1
        self._terminal_order(event.order_id, f"failure:{event.timestamp}:{event.order_id}", event.timestamp)

    def _terminal_order(self, order_id: str, event_id: str, timestamp: float) -> None:
        with self._placement_lock:
            for reservation in self.net_guard.reservations_for_order(order_id):
                if event_id not in reservation.processed_event_ids:
                    self._restore_unfilled_grid_parent_loss(reservation)
                self.net_guard.mark_terminal(
                    reservation.reservation_id,
                    event_id,
                    Decimal(str(timestamp)),
                )
            connector = self.connectors[self.config.execution_connector]
            if self._last_execution_mid > ZERO:
                self._revalidate_resting_orders(
                    connector,
                    self._last_actual_position,
                    self._last_execution_mid,
                )
            self._persist_state(self._last_closed_candles)

    def _restore_unfilled_grid_parent_loss(self, reservation) -> None:
        """Return only an unfilled child's risk to its still-active parent."""

        if (
            reservation.intent == OrderIntent.ACCUMULATION
            and reservation.parent_grid_cycle_id is not None
            and reservation.parent_grid_cycle_id == self._grid_approval_id
            and reservation.reserved_loss_to_stop_quote > ZERO
        ):
            self._grid_parent_remaining_loss_quote += reservation.reserved_loss_to_stop_quote

    def did_complete_funding_payment(self, event: FundingPaymentCompletedEvent):
        if event.trading_pair == self.config.execution_trading_pair:
            event_id = f"funding:{event.market}:{event.timestamp}:{event.amount}"
            self.ledger.record_funding(event_id, Decimal(str(event.amount)))
            self._persist_state(self._last_closed_candles)

    def _event_fee_quote(self, event: OrderFilledEvent) -> Optional[Decimal]:
        quote = self.config.execution_trading_pair.split("-")[-1]
        try:
            value = Decimal(str(event.trade_fee.fee_amount_in_token(
                self.config.execution_trading_pair, Decimal(str(event.price)),
                Decimal(str(event.amount)), quote,
            )))
            if not value.is_finite() or value < ZERO:
                raise ValueError("Invalid converted fee")
            return value
        except Exception:
            fill_id = event.exchange_trade_id or f"{event.order_id}:{event.timestamp}:{event.amount}"
            self._pending_fees[fill_id] = {
                "fee": event.trade_fee.to_json(), "price": str(event.price), "amount": str(event.amount),
            }
            _LOG.warning("Fee conversion unavailable for %s; financial decisions are held", fill_id)
            return None

    def _resolve_pending_fees(self) -> None:
        quote = self.config.execution_trading_pair.split("-")[-1]
        changed = False
        for fill_id, pending in list(self._pending_fees.items()):
            try:
                fee = TradeFeeBase.from_json(pending["fee"])
                value = Decimal(str(fee.fee_amount_in_token(
                    self.config.execution_trading_pair, Decimal(pending["price"]),
                    Decimal(pending["amount"]), quote,
                )))
                if not value.is_finite() or value < ZERO:
                    raise ValueError("Invalid converted fee")
            except Exception:
                continue
            self.ledger.adjust_fill_fee(fill_id, Decimal(pending["amount"]), value)
            del self._pending_fees[fill_id]
            changed = True
        if changed:
            self._persist_state(self._last_closed_candles)

    def _profitable_pmm_reduction(
        self,
        side: OrderSide,
        requested_base: Decimal,
        execution_price: Decimal,
    ) -> bool:
        if not execution_price.is_finite() or execution_price <= ZERO:
            return False
        remaining = requested_base
        expected = ZERO
        for lot in self.ledger.open_lots:
            reducing = (side == OrderSide.SELL and lot.side == LedgerSide.BUY) or (
                side == OrderSide.BUY and lot.side == LedgerSide.SELL
            )
            if not reducing or remaining <= ZERO:
                continue
            take = min(remaining, lot.amount_base)
            fraction = take / lot.amount_base
            entry_fee = lot.entry_fee_quote * fraction
            exit_fee = take * execution_price * self.config.expected_close_fee_rate_override
            funding = lot.funding_pnl_quote * fraction
            expected += (
                lot.side.sign * take * (execution_price - lot.entry_price)
                - entry_fee
                - exit_fee
                + funding
            )
            remaining -= take
        reduced = requested_base - remaining
        return remaining <= self.config.inventory_epsilon and reduced > ZERO and expected >= reduced * execution_price * self.config.min_exit_edge

    def _capture_due_markouts(self) -> None:
        if not self.markout.pending:
            return
        now = Decimal(str(self.current_timestamp))
        try:
            mid = self._execution_mid(self.connectors[self.config.execution_connector])
        except Exception:
            # Do not manufacture a horizon and do not bypass the Data Guard's
            # configured disconnect grace with an immediate supervisor HALT.
            return
        self.markout.record_mid(now, mid)
        self.markout.capture_due(now)

    def _reconcile_runtime_state(self, connector: ConnectorBase, actual_position: Decimal) -> None:
        active_orders = [
            order
            for order in self.get_active_orders(self.config.execution_connector)
            if order.trading_pair == self.config.execution_trading_pair
        ]
        reserved_ids = {
            reservation.client_order_id
            for reservation in self.net_guard.active_reservations
            if reservation.client_order_id
        }
        active_ids = {order.client_order_id for order in active_orders}
        in_flight = getattr(connector, "in_flight_orders", {})
        iterable = in_flight.values() if hasattr(in_flight, "values") else in_flight
        for order in iterable:
            if (
                getattr(order, "trading_pair", None) == self.config.execution_trading_pair
                and not bool(getattr(order, "is_done", False))
            ):
                order_id = getattr(order, "client_order_id", None)
                if order_id:
                    active_ids.add(order_id)
        unknown = active_ids - reserved_ids
        for order_id in unknown:
            self.cancel(
                self.config.execution_connector,
                self.config.execution_trading_pair,
                order_id,
            )
        for reservation in self.net_guard.active_reservations:
            if reservation.client_order_id and reservation.executor_id is None:
                self._attribute_order_reservations(
                    reservation.client_order_id,
                    [reservation],
                )
        now = Decimal(str(self.current_timestamp))
        confirmation_grace = Decimal(str(self.config.execution_price_stale_seconds))
        missing = {
            reservation.client_order_id
            for reservation in self.net_guard.active_reservations
            if reservation.client_order_id and reservation.client_order_id not in active_ids
            and now - reservation.updated_at > confirmation_grace
        }
        self._reservations_reconciled = not unknown and not missing and not self._recovered_unbound_ids
        self._ledger_reconciled = abs(self.ledger.signed_position_base - actual_position) <= self.config.inventory_epsilon
        self._sync_inventory_guard(actual_position)

    def _attribute_order_reservations(
        self,
        order_id: str,
        reservations: List[OrderReservation],
    ) -> None:
        """Resolve controller/executor ownership from live tracked orders."""

        owner = self._executor_owner_for_order(order_id)
        if owner is None:
            return
        controller_id, executor_id = owner
        now = Decimal(str(self.current_timestamp))
        for reservation in reservations:
            self.net_guard.set_attribution(
                reservation.reservation_id,
                controller_id,
                executor_id,
                now,
            )

    def _executor_owner_for_order(self, order_id: str) -> Optional[tuple[str, str]]:
        active = getattr(self.executor_orchestrator, "active_executors", {})
        for controller_id, executors in active.items():
            for executor in executors:
                tracked_orders = [
                    getattr(executor, "_open_order", None),
                    getattr(executor, "_close_order", None),
                ]
                for level in getattr(executor, "grid_levels", []):
                    tracked_orders.extend(
                        [
                            getattr(level, "active_open_order", None),
                            getattr(level, "active_close_order", None),
                        ]
                    )
                if any(
                    tracked is not None and getattr(tracked, "order_id", None) == order_id
                    for tracked in tracked_orders
                ):
                    executor_id = str(getattr(getattr(executor, "config", None), "id", ""))
                    if executor_id:
                        return str(controller_id), executor_id
        return None

    def _sync_inventory_guard(self, actual_position: Decimal) -> None:
        if not self._ledger_reconciled:
            self.inventory_guard.adopt([], actual_position, self.config.inventory_epsilon)
            return
        lots = [
            InventoryLot(
                lot_id=lot.fill_id,
                side=InventorySide.LONG if lot.side == LedgerSide.BUY else InventorySide.SHORT,
                amount_base=lot.amount_base,
                cost_basis=lot.entry_price,
                entry_fees_quote=lot.entry_fee_quote,
                funding_pnl_quote=lot.funding_pnl_quote,
                controller_id=lot.controller_id,
                executor_id=lot.executor_id,
                fill_id=lot.fill_id,
            )
            for lot in self.ledger.open_lots
        ]
        self.inventory_guard.adopt(lots, actual_position, self.config.inventory_epsilon)

    def _restore_state(self) -> None:
        recovery = self._store.load_for_recovery(self._config_hash, self._financial_identity)
        self._recovery_reason = recovery.reason_code
        if recovery.mode == RecoveryMode.NEW:
            return
        if recovery.mode == RecoveryMode.COLD_INITIALIZATION or recovery.state is None:
            self._recovery_blocked = True
            self.state_machine.current_state = ExecutionState.HALT
            self.state_machine.halt_reason = recovery.reason_code
            return
        state = recovery.state
        try:
            # Validate financial components independently of disposable analytics.
            ledger = StrategyLedger.from_dict(state["strategy_ledger"])
            if ledger.strategy_initial_equity_quote != self.config.strategy_initial_equity_quote:
                raise ValueError("Initial capital changes require manual_capital_reset")
            risk_manager = RiskManager(self.config)
            risk_manager.import_state(state["risk_manager"])
            reservations = [OrderReservation.from_dict(item) for item in state["order_reservations"]]
            market_key = f"{self.config.execution_connector}:{self.config.execution_trading_pair}"
            if any(item.market_key != market_key for item in reservations):
                raise ValueError("Checkpoint contains another market")
            pending_fees = dict(state.get("pending_fees", {}))
            for fill_id, pending in pending_fees.items():
                TradeFeeBase.from_json(pending["fee"])
                if fill_id not in ledger.processed_fill_ids:
                    raise ValueError("Pending fee has no recorded fill")
                if Decimal(pending["amount"]) <= ZERO:
                    raise ValueError("Invalid pending fee quantity")
            self.state_machine.import_state(state["state_machine"])
            self.ledger = ledger
            self.risk_manager = risk_manager
            self._pending_fees = pending_fees
            self.net_guard.import_state(state["order_reservations"])
            self._recovered_unbound_ids = {
                item.reservation_id for item in self.net_guard.active_reservations if not item.client_order_id
            }
            if self.ledger.risk_day_started_at > ZERO:
                self._last_risk_day = risk_day_identifier(
                    self.ledger.risk_day_started_at, self.config.risk_day_timezone
                )
            self._transition_history = list(state.get("transition_history", []))[-50:]
            self.state_machine.prepare_recovery(Decimal(str(state.get("timestamp", "0"))))
            self._reset_neutralization()
        except Exception as exc:
            self._recovery_blocked = True
            self._recovery_reason = f"FINANCIAL_STATE_INVALID:{type(exc).__name__}:{exc}"
            self.state_machine.current_state = ExecutionState.HALT
            self.state_machine.halt_reason = self._recovery_reason
            _LOG.exception("Financial recovery blocked; original checkpoint is preserved")
            return
        if recovery.mode == RecoveryMode.EXACT_CHECKPOINT:
            try:
                self._indicator_context_cache = dict(state["indicator_context"])
                self.regime_engine.import_state(state["regime_engine"])
                self.trend_engine.import_state(state["trend_engine"])
                self.data_guard.import_state(state.get("data_guard", {}))
                self.markout = MarkoutTracker.from_dict(state.get("markout_tracker", {}))
            except Exception:
                self.regime_engine = RegimeEngine(self.config)
                self.trend_engine = TrendEngine(self.config)
                self.data_guard = DataQualityGuard(self.config)
                self._indicator_context_cache = None
                self._recovery_reason = "ANALYTICS_REWARM_REQUIRED"

    def _persist_reservations(self, _: List[dict]) -> None:
        if self._persist_ready:
            self._persist_state(self._last_closed_candles)

    def _persist_state(self, frame: pd.DataFrame) -> None:
        if not self._persist_ready or self._recovery_blocked or self._store.error is not None:
            return
        state = {
            "financial_identity": dict(self._financial_identity),
            "pending_fees": dict(self._pending_fees),
            "timestamp": str(self.current_timestamp),
            "strategy_started_at": str(self._strategy_started_at),
            "regime": self._last_regime.current.value if self._last_regime else "MEDIUM",
            "execution_state": self.state_machine.current_state.value,
            "last_processed_candle_ts": self.regime_engine.export_state().get("last_processed_candle_ts"),
            "regime_engine": self.regime_engine.export_state(),
            "trend_engine": self.trend_engine.export_state(),
            "data_guard": self.data_guard.to_dict(),
            "state_machine": self.state_machine.to_dict(),
            "strategy_ledger": self.ledger.to_dict(),
            "inventory_guard": self.inventory_guard.to_dict(),
            "markout_tracker": self.markout.to_dict(),
            "risk_manager": self.risk_manager.to_dict(),
            "order_reservations": self.net_guard.export_state(),
            "grid_parent_remaining_loss_quote": str(self._grid_parent_remaining_loss_quote),
            "grid_approval_id": self._grid_approval_id,
            "grid_approval_created_at": None
            if self._grid_approval_created_at is None
            else str(self._grid_approval_created_at),
            "transition_history": list(self._transition_history),
            "neutralization_started_at": None
            if self._neutralization_started_at is None
            else str(self._neutralization_started_at),
            "neutralization_anchor_price": str(self._neutralization_anchor_price),
            "neutralization_maker_order_id": self._neutralization_maker_order_id,
            "neutralization_escalated": self._neutralization_escalated,
            "recovery_reason": self._recovery_reason,
            "natr": str(self._last_regime.metrics.natr) if self._last_regime else None,
            "vol_rank": str(self._last_regime.metrics.vol_rank) if self._last_regime else None,
            "vol_expansion": str(self._last_regime.metrics.vol_expansion) if self._last_regime else None,
            "trend_score": str(self._last_trend.score) if self._last_trend else None,
            "bb_zscore": str(self._last_bollinger.zscore) if self._last_bollinger else None,
            "strategy_equity_quote": str(self.ledger.strategy_equity_quote),
            "account_equity_quote": str(self._last_account_equity),
            "total_allocation_quote": str(
                self.ledger.strategy_equity_quote * self.config.max_pmm_allocation_pct
            ),
            "max_abs_position_quote": str(
                self.ledger.strategy_equity_quote
                * self.config.max_pmm_allocation_pct
                * self.config.max_abs_position_pct
            ),
            "risk_valuation_price": str(self._last_risk_valuation_price),
            "actual_signed_position_base": str(self._last_actual_position),
            "account_margin_ratio": None
            if self._last_account_margin_ratio is None
            else str(self._last_account_margin_ratio),
            "liquidation_price": None
            if self._last_liquidation_price is None
            else str(self._last_liquidation_price),
            "liquidation_distance": None
            if self._last_liquidation_distance is None
            else str(self._last_liquidation_distance),
            "expected_open_fee_rate": None
            if self.config.expected_open_fee_rate_override is None
            else str(self.config.expected_open_fee_rate_override),
            "expected_close_fee_rate": None
            if self.config.expected_close_fee_rate_override is None
            else str(self.config.expected_close_fee_rate_override),
            "active_controller_id": self._active_controller_id,
            "active_risk_policy_id": AncientFinchStateMachine.policy_for(
                self.state_machine.current_state
            ).value,
            "halt_reason": self.state_machine.halt_reason,
            "indicator_context": self._indicator_context(frame),
        }
        context = state["indicator_context"]
        state["indicator_seed_ts"] = context["as_of_candle_ts"]
        state["indicator_seed_previous_close"] = context["previous_close"]
        state["indicator_seed_wilder_atr"] = context["wilder_atr"]
        self._last_persist_future = self._store.submit(state, self._config_hash)
        self._last_persist_future.add_done_callback(self._state_write_done)

    def _indicator_context(self, frame: pd.DataFrame) -> dict:
        empty = {
            "as_of_candle_ts": None,
            "previous_close": "0",
            "wilder_atr": "0",
            "natr_history": [],
            "close_history": [],
            "required_natr_history": max(self.config.regime_lookback, self.config.expansion_lookback),
            "required_close_history": max(self.config.bb_length - 1, self.config.trend_lookback),
            "candle_interval": self.config.candle_interval,
            "candles_trading_pair": self.config.candles_trading_pair,
            "config_hash": self._config_hash,
        }
        cached = self._indicator_context_cache
        if frame.empty or len(frame) < self.config.natr_length:
            if isinstance(cached, dict) and cached.get("as_of_candle_ts") is not None:
                return dict(cached)
            return empty
        if (
            isinstance(cached, dict)
            and cached.get("as_of_candle_ts") is not None
            and int(cached["as_of_candle_ts"]) == int(frame["timestamp"].iloc[-1])
            and int(cached["as_of_candle_ts"])
            == int(self.regime_engine.export_state().get("last_processed_candle_ts") or -1)
        ):
            return dict(cached)
        high = frame["high"].to_numpy(dtype=float)
        low = frame["low"].to_numpy(dtype=float)
        close = frame["close"].to_numpy(dtype=float)
        atr = wilder_atr(high, low, close, self.config.natr_length)
        natr = atr / close
        finite_natr = natr[np.isfinite(natr)]
        context = {
            "as_of_candle_ts": int(frame["timestamp"].iloc[-1]),
            "previous_close": str(close[-1]),
            "wilder_atr": str(atr[-1]),
            "natr_history": [
                str(item) for item in finite_natr[-max(self.config.regime_lookback, self.config.expansion_lookback):]
            ],
            "close_history": [
                str(item) for item in close[-max(self.config.bb_length - 1, self.config.trend_lookback):]
            ],
            "required_natr_history": max(self.config.regime_lookback, self.config.expansion_lookback),
            "required_close_history": max(self.config.bb_length - 1, self.config.trend_lookback),
            "candle_interval": self.config.candle_interval,
            "candles_trading_pair": self.config.candles_trading_pair,
            "config_hash": self._config_hash,
        }
        self._indicator_context_cache = context
        return dict(context)

    def _force_halt(self, reason: str) -> None:
        now = Decimal(str(getattr(self, "current_timestamp", 0)))
        actual = ZERO
        try:
            actual = self._actual_signed_position(self.connectors[self.config.execution_connector])
        except Exception:
            _LOG.critical("Unable to read actual position during hard halt", exc_info=True)
        decision = self.state_machine.decide(
            TransitionContext(
                market_timestamp=now,
                market_regime=MarketRegime.MEDIUM,
                data_state=DataGuardState.HALT,
                confirmed_trend=None,
                actual_signed_position_base=actual,
                hard_risk_halt=True,
                hard_risk_reason=reason,
            )
        )
        self._last_state_decision = decision
        if decision.changed:
            transition = {
                "timestamp": str(now),
                "previous": decision.previous_state.value,
                "current": decision.execution_state.value,
                "reason": decision.reason_code,
                "risk_policy": decision.risk_policy_id.value,
            }
            self._transition_history.append(transition)
            self._transition_history = self._transition_history[-50:]
            _LOG.warning(
                "ancient_finch_transition previous=%s current=%s reason=%s policy=%s",
                transition["previous"],
                transition["current"],
                transition["reason"],
                transition["risk_policy"],
            )
        self._notify_once(
            f"halt:{reason}",
            f"CRITICAL: Ancient Finch entered HALT: {reason}",
        )
        self._stop_controller(self.config.pmm_controller_id, keep_position=True)
        self._stop_controller(self.config.grid_controller_id, keep_position=True)
        if not self._recovery_blocked and actual.is_finite() and abs(actual) > self.config.inventory_epsilon:
            try:
                self._neutralize(actual)
            except Exception:
                _LOG.critical("Emergency neutralization placement failed", exc_info=True)
        try:
            self._persist_state(self._last_closed_candles)
        except Exception:
            _LOG.critical("Unable to persist latched HALT state", exc_info=True)

    def manual_halt(self, reason: str = "MANUAL_KILL_SWITCH") -> None:
        """Latch HALT and attempt guarded emergency neutralization."""

        self._force_halt(reason)

    def manual_capital_reset(self, reset_id: str, new_initial_equity_quote: Decimal) -> None:
        """Reset strategy capital only after the complete flat-state checklist."""

        connector = self.connectors[self.config.execution_connector]
        actual = self._actual_signed_position(connector)
        active_orders = self.get_active_orders(self.config.execution_connector)
        in_flight = getattr(connector, "in_flight_orders", {})
        in_flight_values = in_flight.values() if hasattr(in_flight, "values") else in_flight
        has_in_flight = any(not bool(getattr(order, "is_done", False)) for order in in_flight_values)
        self.ledger.capital_reset(
            reset_id=reset_id,
            new_initial_equity_quote=new_initial_equity_quote,
            in_halt=self.state_machine.current_state == ExecutionState.HALT,
            actual_position_base=actual,
            inherited_inventory_base=self.inventory_guard.signed_amount_base,
            has_orders=bool(active_orders),
            has_pending_ambiguity=has_in_flight or not self._reservations_reconciled,
            reservation_count=len(self.net_guard.active_reservations),
            inventory_epsilon=self.config.inventory_epsilon,
            reset_timestamp=Decimal(str(self.current_timestamp)),
        )
        reset_decision = self.state_machine.manual_reset(Decimal(str(self.current_timestamp)))
        self._last_state_decision = reset_decision
        self._transition_history.append(
            {
                "timestamp": str(self.current_timestamp),
                "previous": reset_decision.previous_state.value,
                "current": reset_decision.execution_state.value,
                "reason": reset_decision.reason_code,
                "risk_policy": reset_decision.risk_policy_id.value,
            }
        )
        self._transition_history = self._transition_history[-50:]
        self._reset_neutralization()
        self._persist_state(self._last_closed_candles)

    def manual_record_external_cash_flow(self, event_id: str, amount_quote: Decimal) -> None:
        """Record an audited deposit (>0) or withdrawal (<0) for account DD."""

        if not event_id.strip():
            raise ValueError("external cash-flow event_id cannot be empty")
        self.ledger.record_external_cash_flow(event_id, Decimal(str(amount_quote)))
        self._persist_state(self._last_closed_candles)

    def _notify_once(self, key: str, message: str) -> None:
        if key == self._last_notification_key:
            return
        self._last_notification_key = key
        try:
            self.notify_hb_app_with_timestamp(message)
        except Exception:
            _LOG.exception("Unable to publish Ancient Finch notification")

    def format_status(self) -> str:
        decision = self._last_state_decision
        strategy_equity = self.ledger.strategy_equity_quote
        strategy_hwm = self.ledger.strategy_equity_high_watermark
        strategy_drawdown = (
            (strategy_hwm - strategy_equity) / strategy_hwm if strategy_hwm > ZERO else ZERO
        )
        account = self._last_risk_decision.account if self._last_risk_decision else None
        reserved_quote = sum(
            (item.reserved_quote for item in self.net_guard.active_reservations),
            ZERO,
        )
        lines = [
            "Perp MM Guarded",
            f"  state: {self.state_machine.current_state.value}",
            f"  reason: {decision.reason_code if decision else self._recovery_reason}",
            f"  risk_policy: {AncientFinchStateMachine.policy_for(self.state_machine.current_state).value}",
            f"  shadow_mode: {self.config.shadow_mode}",
            f"  recovery_blocked: {self._recovery_blocked}; pending_fee_conversions: {len(self._pending_fees)}",
            f"  market: {self.config.execution_connector}:{self.config.execution_trading_pair}",
            f"  execution_mid: {self._last_execution_mid}",
            f"  risk_valuation_price: {self._last_risk_valuation_price}",
            f"  actual_signed_position_base: {self._last_actual_position}",
            f"  active_reservations: {len(self.net_guard.active_reservations)} ({reserved_quote} quote)",
            f"  strategy_equity/HWM/DD: {strategy_equity} / {strategy_hwm} / {strategy_drawdown}",
            "  strategy_PnL realized/unrealized/fees/funding: "
            f"{self.ledger.realized_trading_pnl_quote} / {self.ledger.unrealized_trading_pnl_quote} / "
            f"{self.ledger.trading_fees_quote} / {self.ledger.funding_pnl_quote}",
            f"  PMM allocation/max_abs: "
            f"{strategy_equity * self.config.max_pmm_allocation_pct} / "
            f"{strategy_equity * self.config.max_pmm_allocation_pct * self.config.max_abs_position_pct}",
            f"  markout BUY ewma/samples: {self.markout.buy_ewma} / {self.markout.buy_samples}",
            f"  markout SELL ewma/samples: {self.markout.sell_ewma} / {self.markout.sell_samples}",
            f"  margin/liquidation critical: {self._last_margin_critical} / {self._last_liquidation_critical}",
            "  account margin_ratio / liquidation_price / distance: "
            f"{self._last_account_margin_ratio} / {self._last_liquidation_price} / "
            f"{self._last_liquidation_distance}",
            "  reconciliation reservations/ledger: "
            f"{self._reservations_reconciled} / {self._ledger_reconciled}",
            f"  grid parent remaining loss: {self._grid_parent_remaining_loss_quote}",
        ]
        if self._last_data_decision:
            lines.append(
                f"  data_guard: {self._last_data_decision.state.value} ({self._last_data_decision.reason_code})"
            )
        if account:
            lines.append(
                "  account equity/adjusted/HWM/DD: "
                f"{account.raw_account_equity_quote} / {account.adjusted_equity_quote} / "
                f"{account.equity_high_watermark_quote} / {account.drawdown_pct}"
            )
        if self._last_grid_geometry:
            geometry = self._last_grid_geometry
            lines.append(
                "  grid direction/start/end/limit/stop: "
                f"{geometry.direction.value} / {geometry.start_price} / {geometry.end_price} / "
                f"{geometry.limit_price} / {geometry.stop_exit_price}"
            )
        if self._transition_history:
            recent = self._transition_history[-1]
            lines.append(
                f"  last_transition: {recent['timestamp']} {recent['previous']} -> "
                f"{recent['current']} ({recent['reason']})"
            )
        if self._last_regime:
            lines.append(f"  regime: {self._last_regime.current.value}")
        if self._last_trend:
            lines.append(
                f"  trend_score: {self._last_trend.score} ({self._last_trend.confirmed_direction})"
            )
        if self._last_risk_decision:
            lines.append(f"  risk: {self._last_risk_decision.reason_code}")
        return "\n".join(lines)
