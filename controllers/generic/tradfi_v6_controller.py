"""Native Hummingbot V2 controller for TradeFi_XGboost TZ v6 (V70-B).

Reuses native Strategy V2 ``ControllerBase`` / ``ControllerConfigBase`` and
``ExecutorAction`` types, delegating package verification to ``V6ForecastController``
and runtime safety + shared cross-instrument 40 req/60s budgeting to
``tradfi.controller`` (zero logic duplication).

Defaults strictly to ``FORECAST_ONLY`` mode, which publishes forecasts and
diagnostics and NEVER emits any ``ExecutorAction``.
"""

from __future__ import annotations

import asyncio
import math
import sys
from collections import deque
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any, Callable, Deque, Dict, List, Literal, Optional

from pydantic import Field, model_validator

from hummingbot.core.data_type.common import MarketDict, OrderType, PositionAction, PositionMode, TradeType
from hummingbot.core.data_type.in_flight_order import OrderState
from hummingbot.data_feed.market_data_provider import MarketDataProvider
from hummingbot.strategy_v2.controllers.controller_base import ControllerBase, ControllerConfigBase
from hummingbot.strategy_v2.executors.order_executor.data_types import ExecutionStrategy, OrderExecutorConfig
from hummingbot.strategy_v2.executors.position_executor.data_types import PositionExecutorConfig, TripleBarrierConfig
from hummingbot.strategy_v2.models.base import RunnableStatus
from hummingbot.strategy_v2.models.executor_actions import CreateExecutorAction, ExecutorAction, StopExecutorAction
from hummingbot.strategy_v2.models.executors import CloseType


def _ensure_tradfi_importable() -> None:
    try:
        import tradfi.controller  # noqa: F401
        return
    except ImportError:
        candidate = Path(__file__).resolve().parents[3] / "quants-lab" / "ML" / "TradeFi_XGboost"
        if candidate.is_dir() and str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))


_ensure_tradfi_importable()

from tradfi.controller import (  # noqa: E402
    V6_SYMBOL_PAIRS,
    SharedRequestBudget,
    V6RuntimeState,
    _finite_decimal,
    _normalize_side,
    _to_utc_ms,
    seconds_to_ms,
)
from tradfi.exits import POLICIES  # noqa: E402
from tradfi.export_v6 import V6ForecastController  # noqa: E402


class TradFiV6ControllerConfig(ControllerConfigBase):
    """Pydantic configuration for native Hummingbot V2 TradeFi TZ v6 controller."""

    controller_name: str = "tradfi_v6_controller"
    controller_type: str = "generic"
    connector_name: str = "binance_perpetual"
    trading_pair: str = "XAU-USDT"
    symbol: str = "XAUUSDT"
    package_dir: str
    checkpoint_path: str
    mode: Literal["FORECAST_ONLY", "TRADING"] = "FORECAST_ONLY"
    position_mode: PositionMode = PositionMode.ONEWAY
    leverage: int = 1
    accepted_manifest_path: Optional[str] = None
    accepted_manifest_sha256: Optional[str] = None
    budget_key: str = "tradfi_v6_default"
    budget_max_requests: int = Field(default=40, ge=1)
    budget_window_sec: float = Field(default=60.0, gt=0.0)
    budget_protective_reserve: int = Field(default=8, ge=0)
    max_order_amount: Decimal = Field(default=Decimal("1"), gt=Decimal("0"))
    entry_time_limit_sec: int = Field(default=3600, gt=0)

    @model_validator(mode="after")
    def validate_v6_config(self) -> "TradFiV6ControllerConfig":
        if self.symbol not in V6_SYMBOL_PAIRS:
            raise ValueError(f"Unsupported TZ v6 symbol: {self.symbol!r}")
        expected_pair = V6_SYMBOL_PAIRS[self.symbol]
        if self.trading_pair != expected_pair:
            raise ValueError(
                f"trading_pair {self.trading_pair!r} does not match symbol {self.symbol!r} (expected {expected_pair!r})"
            )
        if self.position_mode != PositionMode.ONEWAY:
            raise ValueError("TradFiV6Controller strictly requires PositionMode.ONEWAY")
        if self.leverage < 1:
            raise ValueError("leverage must be >= 1")
        if self.mode == "TRADING" and (self.budget_max_requests > 40 or not math.isfinite(self.budget_window_sec)):
            raise ValueError("TradeFi v6 supports at most 40 requests per 60 seconds")
        if self.budget_protective_reserve >= self.budget_max_requests:
            raise ValueError("budget_protective_reserve must be strictly less than budget_max_requests")
        if (self.accepted_manifest_path is None) != (self.accepted_manifest_sha256 is None):
            raise ValueError("accepted_manifest_path and accepted_manifest_sha256 must be supplied together")
        return self

    def update_markets(self, markets: MarketDict) -> MarketDict:
        markets.add_or_update(self.connector_name, self.trading_pair)
        return markets


class TradFiV6Controller(ControllerBase):
    """Native Hummingbot V2 controller enforcing §12.7 safety and §12.8 shared budget."""

    pair_locks: Dict[tuple[str, str], str] = {}

    def __init__(
        self,
        config: TradFiV6ControllerConfig,
        market_data_provider: MarketDataProvider,
        actions_queue: asyncio.Queue,
        update_interval: float = 1.0,
        *,
        shared_budget: Optional[SharedRequestBudget] = None,
        pair_locks: Optional[Dict[tuple[str, str], str]] = None,
        require_accepted_store: Any = None,
        export_run_id: Optional[str] = None,
        predictor: Optional[Callable] = None,
    ) -> None:
        # Verify the package and trading authorization gate BEFORE starting controller state.
        allow_trading = config.mode == "TRADING"
        self.v6 = V6ForecastController(
            config.package_dir,
            allow_trading=allow_trading,
            require_accepted_store=require_accepted_store,
            accepted_manifest_path=config.accepted_manifest_path,
            accepted_manifest_sha256=config.accepted_manifest_sha256,
            export_run_id=export_run_id,
            predictor=predictor,
        )
        if allow_trading and (self.v6.package_mode != "TRADING" or not self.v6.execution_authorized):
            raise ValueError("BLOCKED: TRADING mode requires an authorized CONFIRMED V70 TRADING package")
        pkg_symbols = self.v6.manifest.get("symbols") or []
        if config.symbol not in set(pkg_symbols):
            raise ValueError(
                f"BLOCKED: controller symbol {config.symbol!r} not covered by verified package symbols {list(pkg_symbols)}"
            )

        super().__init__(
            config=config,
            market_data_provider=market_data_provider,
            actions_queue=actions_queue,
            update_interval=update_interval,
        )
        self._account_budget = SharedRequestBudget.shared(f"tradfi_v6:account:{config.connector_name}")
        local_budget_key = (f"tradfi_v6:local:{config.budget_key}:{config.budget_max_requests}:"
                            f"{config.budget_window_sec}:{config.budget_protective_reserve}")
        self.budget: SharedRequestBudget = (
            shared_budget
            if shared_budget is not None
            else SharedRequestBudget.shared(
                local_budget_key,
                max_requests=config.budget_max_requests,
                window_sec=config.budget_window_sec,
                protective_reserve=config.budget_protective_reserve,
            )
        )
        locks = pair_locks if pair_locks is not None else self.pair_locks
        pair_key = (config.connector_name, config.trading_pair)
        self.runtime = V6RuntimeState(
            symbol=config.symbol,
            trading_pair=config.trading_pair,
            mode=config.mode,
            position_mode=config.position_mode,
            checkpoint_path=config.checkpoint_path,
            package_hash=self.v6.package_hash,
            budget=self.budget,
            pair_locks=locks,
            pair_key=pair_key,
        )
        self.runtime.restore()

        self._bar_queue: Deque[Dict[str, Any]] = deque()
        self._pending_entry_intents: Deque[Dict[str, Any]] = deque()
        self._pending_exit_intents: Deque[Dict[str, Any]] = deque()
        self._pending_cancel_intents: Deque[str] = deque()
        self._stopping_executors: set[str] = set()
        self._position_closes: set[str] = set()
        self.last_action_reject_reason: Optional[str] = None
        self.processed_data: Dict[str, Any] = {
            "mode": config.mode,
            "package_type": self.v6.package_type,
            "package_hash": self.v6.package_hash,
            "forecasts": {},
            "diagnostics": {
                "actions_emitted": 0,
                "execution_authorized": self.v6.execution_authorized,
            },
        }

    def _now_ms(self) -> int:
        return seconds_to_ms(self.market_data_provider.time())

    def _connector_position_qty(self, connector: Any) -> Optional[Decimal]:
        if not getattr(connector, "ready", False) or getattr(connector, "position_mode", None) != PositionMode.ONEWAY:
            return None
        positions = getattr(connector, "account_positions", None)
        if not isinstance(positions, dict):
            return None
        total = Decimal("0")
        has_position = False
        for pos in positions.values():
            if getattr(pos, "trading_pair", None) != self.config.trading_pair:
                continue
            try:
                amount = _finite_decimal(pos.amount, name="connector position")
            except (AttributeError, ValueError):
                return None
            if amount != 0:
                if has_position:
                    return None
                has_position = True
            pos_side = getattr(pos, "position_side", None)
            side_name = str(getattr(pos_side, "name", pos_side) or "BOTH").upper()
            if side_name == "SHORT":
                total -= abs(amount)
            elif side_name == "LONG":
                total += abs(amount)
            else:
                total += amount
        return total

    def backfill_ready(self, ready: bool = True) -> None:
        self.runtime.mark_history_ready(ready)

    def ingest_bar(self, bar: Dict[str, Any]) -> tuple[bool, str]:
        try:
            if _to_utc_ms(bar["bar_start"]) + 60_000 > self._now_ms():
                return False, "NOT_FINAL_BAR"
        except (KeyError, TypeError, ValueError):
            return False, "INVALID_BAR_TIMESTAMP"
        return self.runtime.validate_and_record_bar(bar)

    def queue_bar(self, bar: Dict[str, Any]) -> None:
        self._bar_queue.append(bar)

    def on_fill(
        self,
        fill_id: str,
        side: TradeType | str,
        qty: Decimal | str | float,
        *,
        order_id: Optional[str] = None,
    ) -> tuple[bool, Decimal]:
        return self.runtime.record_fill(fill_id, side, qty, order_id=order_id)

    def reconcile_from_exchange(
        self,
        actual_position_qty: Decimal | str | float,
        *,
        open_orders=(),
        lost_orders=(),
        completed_ids=(),
        provider_ready: bool = True,
        clear_recovery: bool = False,
    ) -> bool:
        return self.runtime.reconcile(
            actual_position_qty,
            open_orders=open_orders,
            lost_orders=lost_orders,
            completed_ids=completed_ids,
            provider_ready=provider_ready,
            clear_recovery=clear_recovery,
        )

    def submit_forecast_event(
        self,
        event: Dict[str, Any],
        feature_row: Dict[str, Any],
        *,
        entry_signal: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Run verified v6 forecast and optionally queue a gated entry intent (TRADING only)."""
        if str(event.get("symbol")) != self.config.symbol:
            raise ValueError(
                f"BLOCKED: event symbol {event.get('symbol')!r} does not match controller symbol {self.config.symbol!r}"
            )
        result = self.v6.predict_event(event, feature_row)
        self.processed_data = {
            **result,
            "mode": self.config.mode,
            "diagnostics": {
                **result.get("diagnostics", {}),
                "actions_emitted": 0,
            },
        }
        if self.config.mode == "TRADING" and entry_signal is not None:
            pred_statuses = result.get("diagnostics", {}).get("prediction_statuses", {})
            forecasts = result.get("forecasts", {})
            all_valid = (
                bool(pred_statuses)
                and all(s == "VALID" for s in pred_statuses.values())
                and bool(forecasts)
                and all(
                    v is not None and not isinstance(v, bool) and math.isfinite(float(v))
                    for v in forecasts.values()
                )
            )
            if not all_valid:
                self.last_action_reject_reason = "FORECAST_NOT_VALID"
                return self.processed_data
            try:
                event_side = event["side"]
                if isinstance(event_side, bool) or event_side not in (-1, 1):
                    raise ValueError("invalid event side")
                side = TradeType.BUY if event_side == 1 else TradeType.SELL
                if _normalize_side(entry_signal["side"]) != side:
                    self.last_action_reject_reason = "EVENT_SIDE_MISMATCH"
                    return self.processed_data
                execution = self.v6.manifest["execution_and_risk"]
                exit_policy = execution["exit_policy"]
                selected = next((row["selected_policy"] for row in execution["selections"]
                                 if row.get("fold_id") == self.v6.manifest["final_fold_id"]
                                 and row.get("candidate_id") == self.v6.manifest["selected_candidate_id"]), "NO_TRADE")
                scenario = entry_signal.get("scenario", "Base")
                if not isinstance(scenario, str):
                    self.last_action_reject_reason = "FROZEN_POLICY_REJECTED"
                    return self.processed_data
                policy_ok, policy_reason = self._policy_allows(event, selected, execution, forecasts, scenario=scenario)
                if not policy_ok:
                    self.last_action_reject_reason = policy_reason
                    return self.processed_data
                completed_at = _to_utc_ms(event["T"])
                event_decision = _to_utc_ms(event["decision_ts"])
                event_available = _to_utc_ms(event["max_feature_available_ts"])
                now = self._now_ms()
                if (completed_at % 60_000 or not completed_at <= event_available <= event_decision <= now
                        or self.runtime.last_bar_start_ms is None
                        or self.runtime.last_bar_start_ms < completed_at - 60_000
                        or event.get("is_final") is False):
                    self.last_action_reject_reason = "EVENT_NOT_AVAILABLE"
                    return self.processed_data
                signal_available = _to_utc_ms(entry_signal["available_ts_ms"])
                signal_decision = _to_utc_ms(entry_signal["decision_ts_ms"])
                if signal_decision < signal_available:
                    self.last_action_reject_reason = "INVALID_TIMING"
                    return self.processed_data
                if signal_available > now or signal_decision > now:
                    self.last_action_reject_reason = "SIGNAL_NOT_AVAILABLE"
                    return self.processed_data
                deadline = min(_to_utc_ms(entry_signal["entry_deadline_ms"]), _to_utc_ms(event["x"]),
                               event_decision + int(exit_policy["prediction_ttl_ms"]),
                               event_decision + int(execution["execution_profile"]["entry_deadline_ms"]))
                effective_available = max(event_available, signal_available)
                effective_decision = max(event_decision, signal_decision)
                if deadline < now or deadline < effective_decision:
                    self.last_action_reject_reason = "ENTRY_DEADLINE_EXPIRED"
                    return self.processed_data
                self._pending_entry_intents.append({
                    "event_id": str(event["event_id"]), "side": side, "qty": entry_signal["qty"],
                    "available_ts_ms": effective_available, "decision_ts_ms": effective_decision, "entry_deadline_ms": deadline,
                    "entry_price": entry_signal.get("entry_price"),
                })
            except (KeyError, TypeError, ValueError, AttributeError):
                self.last_action_reject_reason = "INVALID_ENTRY_EVENT"
        return self.processed_data

    def _policy_allows(self, event, selected, execution, forecasts, *, scenario: str = "Base") -> tuple[bool, Optional[str]]:
        if (event.get("eligible") is not True or execution["policy_admitted"] is not True
                or selected not in POLICIES or selected == "NO_TRADE"):
            return False, "FROZEN_POLICY_REJECTED"
        if not selected.startswith(("LEVEL", "IMPULSE")):
            return True, None
        if selected.startswith("IMPULSE") and not self.v6.manifest["selected_candidate_id"].endswith(":I"):
            return False, "FROZEN_POLICY_REJECTED"
        try:
            policy = execution["exit_policy"]
            p_hit = forecasts.get("M5:d1")
            if p_hit is None or isinstance(p_hit, bool) or not math.isfinite(float(p_hit)):
                return False, "FROZEN_POLICY_REJECTED"
            p_hit_val = float(p_hit)
            if not (0.0 <= p_hit_val <= 1.0) or p_hit_val < float(policy["p_hit_threshold"]):
                return False, "FROZEN_POLICY_REJECTED"
            if selected.endswith("ADAPTIVE") and forecasts.get("M4:q50", 0) <= 0:
                return False, "FROZEN_POLICY_REJECTED"
            if policy["stop_mode"] == "mae_q80" and forecasts.get("M3:q80", 0) <= 0:
                return False, "FROZEN_POLICY_REJECTED"
            distance = (
                _finite_decimal(forecasts["M4:q50"], name="M4:q50")
                if selected.endswith("ADAPTIVE")
                else _finite_decimal(policy["fixed_tp_atr"], name="fixed_tp_atr")
            )
            atr = _finite_decimal(event["A"], name="A")
            close = _finite_decimal(event["C"], name="C")
            if distance <= Decimal("0") or atr <= Decimal("0") or close <= Decimal("0"):
                return False, "FROZEN_POLICY_REJECTED"
            cost = execution["execution_profile"]["scenarios"][scenario]
            roundtrip_cost_bps = Decimal("2") * (
                _finite_decimal(cost["taker_fee_bps"], name="taker_fee_bps")
                + _finite_decimal(cost["half_spread_bps"], name="half_spread_bps")
                + _finite_decimal(cost["slippage_bps"], name="slippage_bps")
            )
            headroom_bps = distance * atr / close * Decimal("10000") - roundtrip_cost_bps
            min_edge_bps = _finite_decimal(policy["min_edge_bps"], name="min_edge_bps")
            if headroom_bps <= min_edge_bps:
                return False, "INSUFFICIENT_TARGET_COST_HEADROOM"
        except (KeyError, TypeError, ValueError):
            return False, "FROZEN_POLICY_REJECTED"
        return True, None

    def submit_exit_intent(self, qty: Decimal | str | float, *, reason: str = "POLICY_EXIT") -> None:
        try:
            qty = _finite_decimal(qty, name="exit quantity")
            if qty <= 0:
                raise ValueError("exit quantity must be positive")
        except ValueError:
            self.last_action_reject_reason = "INVALID_EXIT_QUANTITY"
            return
        self._pending_exit_intents.append({"qty": qty, "reason": reason})

    def submit_cancel_intent(self, executor_id: str) -> None:
        if executor_id not in self._stopping_executors and executor_id not in self._pending_cancel_intents:
            self._pending_cancel_intents.append(executor_id)

    def _close_quantity(self, connector, side, requested):
        if requested <= 0:
            return Decimal("0")
        position = self._connector_position_qty(connector)
        if position is None:
            return None
        if position == 0 or (position < 0) != (side == TradeType.BUY):
            return Decimal("0")
        amount = max(Decimal("0"), min(requested, abs(position)))
        return connector.quantize_order_amount(trading_pair=self.config.trading_pair, amount=amount)

    def _position_close_quantity(self, connector, side, requested):
        if requested <= 0:
            return Decimal("0")
        if self.runtime.pending_exits:
            return None
        amount = self._close_quantity(connector, side, requested)
        if amount is None:
            return None
        if amount == Decimal("0"):
            expected = self.runtime.expected_position_qty
            has_expected_exposure = expected != Decimal("0") and (expected < Decimal("0")) == (side == TradeType.BUY)
            uncertain = self.runtime.block_reason in (
                "MISSING_EXCHANGE_TRADE_ID",
                "LOST_ORDER",
                "UNCERTAIN_ORDER_STATUS",
                "POSITION_MISMATCH",
                "EXECUTOR_TERMINATED_WITH_UNCERTAIN_ORDER",
            )
            if has_expected_exposure or uncertain or self.runtime.actual_position_qty is None:
                return None
        return amount

    def _is_entry_expired(self, connector, *, executor_id: str, deadline: int) -> bool:
        if self._now_ms() <= deadline:
            return False
        if self.runtime.expected_position_qty != Decimal("0"):
            return False
        if self.runtime.actual_position_qty not in (None, Decimal("0")):
            return False
        if self.runtime.has_active_open_orders:
            return False
        orders = getattr(connector, "in_flight_orders", None)
        if orders is None or any(
            self.runtime._order_pair(order) in (None, self.config.trading_pair)
            and not self.runtime._order_is_done(order)
            for order in orders.values()
        ):
            return False
        return True

    def _authorize_request(self, category, connector, *, executor_id, deadline=None):
        now = self._now_ms()
        if category == "entry":
            pending = self.runtime.pending_order
            if (now > deadline or pending is None or pending["executor_id"] != executor_id
                    or not self.runtime.history_ready or not self.runtime.reconciled
                    or self.runtime.recovery_required or self.runtime.entry_blocked
                    or self.runtime.has_active_open_orders or self._connector_position_qty(connector) != 0):
                self.last_action_reject_reason = "ENTRY_DEADLINE_EXPIRED" if now > deadline else "ENTRY_NOT_READY"
                return False
            orders = getattr(connector, "in_flight_orders", None)
            if orders is None or any(
                self.runtime._order_pair(order) in (None, self.config.trading_pair)
                and not self.runtime._order_is_done(order) for order in orders.values()
            ):
                self.last_action_reject_reason = "OPEN_ORDERS_PRESENT"
                return False
        allowed, reason = self.budget.try_acquire(now / 1000.0, category=category, account_budget=self._account_budget)
        if not allowed:
            self.last_action_reject_reason = reason
        elif category == "exit" and deadline is not None:
            self._position_closes.add(executor_id)
        return allowed

    def _record_executor_fill(self, event):
        if not event.exchange_trade_id:
            self.runtime.flag_uncertain_status("MISSING_EXCHANGE_TRADE_ID")
            return
        self.on_fill(f"{event.order_id}:{event.exchange_trade_id}", event.trade_type, event.amount, order_id=event.order_id)

    async def update_processed_data(self) -> None:
        connector = None
        if hasattr(self.market_data_provider, "get_connector"):
            try:
                connector = self.market_data_provider.get_connector(self.config.connector_name)
            except (ValueError, KeyError):
                connector = None
        actual_pos = self._connector_position_qty(connector)
        if actual_pos is None:
            self.runtime.reconciled = False
        else:
            orders_map = getattr(connector, "in_flight_orders", None)
            tracker = getattr(connector, "_order_tracker", None)
            if orders_map is None:
                self.runtime.reconciled = False
            else:
                lost_map = getattr(tracker, "lost_orders", {}) or {}
                completed_ids = []
                for executor in self.executors_info or []:
                    if getattr(executor, "status", None) != RunnableStatus.TERMINATED and not getattr(executor, "is_done", False):
                        continue
                    pending = self.runtime.pending_order
                    owns_entry = pending is not None and pending["executor_id"] == executor.id
                    owns_exit = executor.id in self.runtime.pending_exits
                    if (owns_entry or owns_exit) and not self._executor_completion_known(executor, owns_entry):
                        self.runtime.flag_uncertain_status("EXECUTOR_TERMINATED_WITH_UNCERTAIN_ORDER")
                        continue
                    completed_ids.append(executor.id)
                self._position_closes.difference_update(completed_ids)
                self.runtime.reconcile(actual_pos, open_orders=orders_map.values(),
                                       lost_orders=lost_map.values(), completed_ids=completed_ids)
        while self._bar_queue:
            self.ingest_bar(self._bar_queue.popleft())

    @staticmethod
    def _executor_completion_known(executor, owns_entry: bool) -> bool:
        close_type = getattr(executor, "close_type", None)
        if close_type == CloseType.FAILED:
            return False
        if close_type != CloseType.POSITION_HOLD:
            return True
        if owns_entry:
            return False
        info = executor.custom_info
        order_id = info.get("order_id")
        # OrderExecutor also reports POSITION_HOLD on a normal completed close.
        # If it still references an order, require a terminal exchange state.
        terminal = {str(state.value) for state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED)}
        return order_id is None or any(
            order.get("client_order_id") == order_id and order.get("last_state") in terminal
            for order in info.get("held_position_orders", [])
        )

    def determine_executor_actions(self) -> List[ExecutorAction]:
        # FORECAST_ONLY NEVER emits any ExecutorAction, even on extreme forecasts (T19).
        if self.config.mode != "TRADING" or not self.v6.execution_authorized:
            self._pending_entry_intents.clear()
            self._pending_exit_intents.clear()
            self._pending_cancel_intents.clear()
            self.last_action_reject_reason = "FORECAST_ONLY"
            if "diagnostics" in self.processed_data:
                self.processed_data["diagnostics"]["actions_emitted"] = 0
            return []

        now_ms = self._now_ms()
        now_sec = now_ms / 1000.0
        actions: List[ExecutorAction] = []

        while self._pending_cancel_intents:
            executor_id = self._pending_cancel_intents.popleft()
            self._stopping_executors.add(executor_id)
            actions.append(StopExecutorAction(controller_id=self.config.id, executor_id=executor_id))

        while self._pending_exit_intents:
            exit_intent = self._pending_exit_intents.popleft()
            pending = self.runtime.pending_order
            if pending is not None:
                # The entry executor owns the position until termination. Route full policy
                # exits through it so timer, stop and policy cannot race separate orders.
                position = self.runtime.actual_position_qty
                if position is None or not self.runtime.reconciled:
                    self._pending_exit_intents.appendleft(exit_intent)
                    self.last_action_reject_reason = "NOT_RECONCILED"
                    break
                executor_id = pending["executor_id"]
                if exit_intent["qty"] >= abs(position):
                    if executor_id not in self._stopping_executors:
                        self._stopping_executors.add(executor_id)
                        actions.append(StopExecutorAction(controller_id=self.config.id, executor_id=executor_id))
                    continue
                if executor_id in self._position_closes or executor_id in self._stopping_executors:
                    self.last_action_reject_reason = "POSITION_CLOSE_PENDING"
                    continue
            if not self.runtime.reconciled or self.runtime.actual_position_qty is None:
                self.last_action_reject_reason = "NOT_RECONCILED"
                self._pending_exit_intents.appendleft(exit_intent)
                break
            if self.runtime.pending_exits:
                self.last_action_reject_reason = "POSITION_CLOSE_PENDING"
                continue
            exit_side, qty = self.runtime.clamp_oneway_exit(exit_intent["qty"])
            if exit_side is None:
                self.last_action_reject_reason = "NO_POSITION_TO_EXIT"
                continue
            exit_cfg = OrderExecutorConfig(
                timestamp=now_sec,
                connector_name=self.config.connector_name,
                trading_pair=self.config.trading_pair,
                side=exit_side,
                amount=qty,
                position_action=PositionAction.CLOSE,
                execution_strategy=ExecutionStrategy.MARKET,
                leverage=self.config.leverage,
            )
            _, reserved, reason = self.runtime.prepare_exit_order(qty, now_ms, executor_id=exit_cfg.id, charge_request=False)
            if not reserved:
                self.last_action_reject_reason = reason
                continue
            exit_cfg._request_guard = partial(self._authorize_request, executor_id=exit_cfg.id)
            exit_cfg._close_quantity = self._close_quantity
            exit_cfg._on_order_submitted = partial(self.runtime.bind_exit_order, exit_cfg.id)
            exit_cfg._on_fill = self._record_executor_fill
            actions.append(CreateExecutorAction(controller_id=self.config.id, executor_config=exit_cfg))

        # 3. New entries last (strictly gated by readiness, checkpoint, pending-lock, deadline, and reserve).
        while self._pending_entry_intents:
            intent = self._pending_entry_intents.popleft()
            try:
                norm_side = _normalize_side(intent["side"])
                raw_qty = _finite_decimal(intent["qty"], name="qty")
                if raw_qty <= Decimal("0"):
                    raise ValueError("qty must be positive")
                qty = min(raw_qty, self.config.max_order_amount)
                avail_ms = _to_utc_ms(intent["available_ts_ms"])
                dec_ms = _to_utc_ms(intent["decision_ts_ms"])
                deadline_ms = _to_utc_ms(intent["entry_deadline_ms"])
                raw_price = intent.get("entry_price")
                entry_price = None
                if raw_price is not None:
                    entry_price = _finite_decimal(raw_price, name="entry_price")
                    if entry_price <= Decimal("0"):
                        raise ValueError("entry_price must be positive")
                triple = TripleBarrierConfig(
                    open_order_type=OrderType.MARKET,
                    stop_loss_order_type=OrderType.MARKET,
                    take_profit_order_type=OrderType.MARKET,
                    time_limit_order_type=OrderType.MARKET,
                    time_limit=self.config.entry_time_limit_sec,
                )
                entry_cfg = PositionExecutorConfig(
                    timestamp=now_sec,
                    connector_name=self.config.connector_name,
                    trading_pair=self.config.trading_pair,
                    side=norm_side,
                    amount=qty,
                    entry_price=entry_price,
                    triple_barrier_config=triple,
                    leverage=self.config.leverage,
                )
            except (KeyError, TypeError, ValueError):
                self.last_action_reject_reason = "INVALID_ORDER_PARAMS"
                continue
            ok, reason = self.runtime.reserve_entry(
                event_id=intent["event_id"],
                executor_id=entry_cfg.id,
                side=norm_side,
                qty=qty,
                available_ts_ms=avail_ms,
                decision_ts_ms=dec_ms,
                entry_deadline_ms=deadline_ms,
                now_ms=now_ms,
                charge_request=False,
            )
            if not ok:
                self.last_action_reject_reason = reason
                continue
            self.last_action_reject_reason = None
            entry_cfg._request_guard = partial(self._authorize_request, executor_id=entry_cfg.id, deadline=deadline_ms)
            entry_cfg._close_quantity = self._position_close_quantity
            entry_cfg._on_fill = self._record_executor_fill
            entry_cfg._entry_expired = partial(self._is_entry_expired, executor_id=entry_cfg.id, deadline=deadline_ms)
            actions.append(CreateExecutorAction(controller_id=self.config.id, executor_config=entry_cfg))

        if "diagnostics" in self.processed_data:
            self.processed_data["diagnostics"]["actions_emitted"] = len(actions)
        return actions

    def get_custom_info(self) -> dict:
        now_ms = self._now_ms() if getattr(self.market_data_provider, "time", None) else None
        return {
            "controller_name": self.config.controller_name,
            "package_hash": self.v6.package_hash,
            "package_mode": self.v6.package_mode,
            "runtime": self.runtime.status_snapshot(now_ms=now_ms),
            "account_budget": self._account_budget.snapshot(now_ms / 1000.0) if now_ms is not None else None,
            "last_action_reject_reason": self.last_action_reject_reason,
        }

    def to_format_status(self) -> List[str]:
        snap = self.runtime.status_snapshot()
        return [
            f"TradFiV6 [{snap['symbol']}] mode={snap['mode']} pkg={self.v6.package_hash[:12]}",
            f"ready(hist={snap['history_ready']}, rec={snap['reconciled']}) "
            f"blocked={snap['entry_blocked']} ({snap['block_reason']})",
            f"pos(exp={snap['expected_position_qty']}, act={snap['actual_position_qty']}) "
            f"pending={snap['pending_order'] is not None}",
        ]
