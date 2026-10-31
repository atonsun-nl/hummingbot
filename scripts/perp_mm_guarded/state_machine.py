"""Execution-state supervisor separated from exchange and controller APIs."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Optional

from .config import ExecutionState, GridDirection, MarketRegime, RiskPolicyId
from .data_guard import DataGuardState


ZERO = Decimal("0")


@dataclass(frozen=True)
class TransitionContext:
    market_timestamp: Decimal
    market_regime: MarketRegime
    data_state: DataGuardState
    confirmed_trend: Optional[GridDirection]
    actual_signed_position_base: Decimal
    active_entry_executors: int = 0
    old_domain_reservations_safe: bool = True
    inherited_inventory_compatible: bool = True
    grid_capacity_available: bool = True
    hard_risk_halt: bool = False
    hard_risk_reason: Optional[str] = None


@dataclass(frozen=True)
class StateDecision:
    previous_state: ExecutionState
    execution_state: ExecutionState
    target_state: Optional[ExecutionState]
    risk_policy_id: RiskPolicyId
    reason_code: str
    changed: bool
    cancel_entries: bool
    neutralize: bool


class AncientFinchStateMachine:
    TRADING_STATES = {
        ExecutionState.LOW_PMM,
        ExecutionState.HIGH_GRID_LONG,
        ExecutionState.HIGH_GRID_SHORT,
    }

    POLICY_MAP = {
        ExecutionState.LOW_PMM: RiskPolicyId.LOW_PMM_SIGNED,
        ExecutionState.HIGH_GRID_LONG: RiskPolicyId.HIGH_GRID_LONG,
        ExecutionState.HIGH_GRID_SHORT: RiskPolicyId.HIGH_GRID_SHORT,
    }

    def __init__(self, config: object, initial_state: ExecutionState = ExecutionState.WARMUP):
        self.config = config
        self.current_state = initial_state
        self.target_state: Optional[ExecutionState] = None
        self.state_entered_market_ts = ZERO
        self.transition_started_at: Optional[Decimal] = None
        self.halt_reason: Optional[str] = None

    @classmethod
    def policy_for(cls, state: ExecutionState) -> RiskPolicyId:
        return cls.POLICY_MAP.get(state, RiskPolicyId.REDUCTION_ONLY)

    def decide(self, context: TransitionContext) -> StateDecision:
        previous = self.current_state
        if context.hard_risk_halt:
            return self._enter(
                ExecutionState.HALT,
                context.market_timestamp,
                context.hard_risk_reason or "HARD_RISK_OVERRIDE",
                neutralize=True,
            )
        if self.current_state == ExecutionState.HALT:
            return self._decision(previous, "HALT_LATCHED", cancel=True, neutralize=True)
        if context.data_state == DataGuardState.HALT:
            return self._enter(ExecutionState.HALT, context.market_timestamp, "DATA_GUARD_HALT", neutralize=True)
        if context.data_state == DataGuardState.DATA_HOLD:
            return self._enter(ExecutionState.DATA_HOLD, context.market_timestamp, "DATA_UNHEALTHY")
        if context.data_state == DataGuardState.WARMUP:
            return self._enter(ExecutionState.WARMUP, context.market_timestamp, "WARMUP_OR_RECOMPUTE")
        if self.current_state == ExecutionState.DATA_HOLD and context.data_state == DataGuardState.HEALTHY:
            return self._enter(ExecutionState.WARMUP, context.market_timestamp, "DATA_HOLD_RECOVERY_WARMUP")

        desired, desired_reason = self._desired_state(context)
        if self.current_state == ExecutionState.TRANSITION:
            timeout = Decimal(str(getattr(self.config, "transition_timeout", 180)))
            if self.transition_started_at is not None and context.market_timestamp - self.transition_started_at >= timeout:
                return self._enter(ExecutionState.HALT, context.market_timestamp, "TRANSITION_TIMEOUT", neutralize=True)
            ready = (
                context.active_entry_executors == 0
                and context.old_domain_reservations_safe
                and context.inherited_inventory_compatible
            )
            if not ready:
                neutralize = not context.inherited_inventory_compatible
                return self._decision(previous, "TRANSITION_DRAINING", cancel=True, neutralize=neutralize)
            target = self.target_state or desired
            self.target_state = None
            self.transition_started_at = None
            return self._enter(target, context.market_timestamp, "TRANSITION_COMPLETE")

        if desired == self.current_state:
            return self._decision(previous, desired_reason)

        # Safe/warm states have no accumulation owner, but we still use the
        # explicit transition state before enabling a new trading controller.
        needs_transition = (
            desired in self.TRADING_STATES
            or self.current_state in self.TRADING_STATES
            or self.current_state == ExecutionState.HIGH_SAFE
        )
        if needs_transition:
            self.target_state = desired
            self.transition_started_at = context.market_timestamp
            incompatible_reversal = (
                self.current_state in {ExecutionState.HIGH_GRID_LONG, ExecutionState.HIGH_GRID_SHORT}
                and desired in {ExecutionState.HIGH_GRID_LONG, ExecutionState.HIGH_GRID_SHORT}
                and self.current_state != desired
            )
            return self._enter(
                ExecutionState.TRANSITION,
                context.market_timestamp,
                "DIRECTION_REVERSAL" if incompatible_reversal else "REGIME_TRANSITION",
                neutralize=incompatible_reversal or not context.inherited_inventory_compatible,
            )
        return self._enter(desired, context.market_timestamp, desired_reason)

    def _desired_state(self, context: TransitionContext) -> tuple[ExecutionState, str]:
        if context.market_regime == MarketRegime.LOW:
            return ExecutionState.LOW_PMM, "REGIME_LOW"
        if getattr(self.config, "pmm_continuous_quoting", False):
            if context.market_regime == MarketRegime.MEDIUM:
                return ExecutionState.LOW_PMM, "REGIME_MEDIUM_PMM"
            return ExecutionState.LOW_PMM, "REGIME_HIGH_PMM"
        if context.market_regime == MarketRegime.MEDIUM:
            return ExecutionState.MEDIUM_SAFE, "REGIME_MEDIUM"
        if not getattr(self.config, "enable_high_grid", True):
            return ExecutionState.HIGH_SAFE, "HIGH_GRID_DISABLED"
        if context.confirmed_trend is None:
            return ExecutionState.HIGH_SAFE, "TREND_UNCERTAIN"
        if not context.grid_capacity_available:
            return ExecutionState.HIGH_SAFE, "INSUFFICIENT_RISK_BUDGET"
        if context.confirmed_trend == GridDirection.LONG:
            return ExecutionState.HIGH_GRID_LONG, "HIGH_TREND_LONG"
        return ExecutionState.HIGH_GRID_SHORT, "HIGH_TREND_SHORT"

    def manual_reset(self, market_timestamp: Decimal) -> StateDecision:
        if self.current_state != ExecutionState.HALT:
            raise RuntimeError("manual reset is valid only from HALT")
        self.halt_reason = None
        self.target_state = None
        self.transition_started_at = None
        return self._enter(ExecutionState.WARMUP, market_timestamp, "MANUAL_RESET")

    def force_rewarm(self, market_timestamp: Decimal, reason: str) -> StateDecision:
        """Fail closed after an indicator replay fault without clearing HALT."""

        if self.current_state == ExecutionState.HALT:
            return self._decision(
                ExecutionState.HALT,
                "HALT_LATCHED",
                cancel=True,
                neutralize=True,
            )
        self.target_state = None
        self.transition_started_at = None
        return self._enter(ExecutionState.WARMUP, market_timestamp, reason)

    def prepare_recovery(self, market_timestamp: Decimal) -> StateDecision:
        """Require reconciliation after restart without clearing a HALT latch."""

        if self.current_state == ExecutionState.HALT:
            return self._decision(
                ExecutionState.HALT,
                "HALT_LATCHED_AFTER_RESTART",
                cancel=True,
                neutralize=True,
            )
        return self.force_rewarm(market_timestamp, "RECOVERY_RECONCILIATION")

    def _enter(
        self,
        state: ExecutionState,
        market_timestamp: Decimal,
        reason: str,
        neutralize: bool = False,
    ) -> StateDecision:
        previous = self.current_state
        if state != self.current_state:
            self.current_state = state
            self.state_entered_market_ts = market_timestamp
        if state == ExecutionState.HALT:
            self.halt_reason = reason
        return StateDecision(
            previous_state=previous,
            execution_state=self.current_state,
            target_state=self.target_state,
            risk_policy_id=self.policy_for(self.current_state),
            reason_code=reason,
            changed=previous != self.current_state,
            cancel_entries=self.current_state in {
                ExecutionState.WARMUP,
                ExecutionState.MEDIUM_SAFE,
                ExecutionState.HIGH_SAFE,
                ExecutionState.DATA_HOLD,
                ExecutionState.TRANSITION,
                ExecutionState.HALT,
            },
            neutralize=neutralize,
        )

    def _decision(self, previous: ExecutionState, reason: str, cancel: bool = False, neutralize: bool = False) -> StateDecision:
        return StateDecision(
            previous_state=previous,
            execution_state=self.current_state,
            target_state=self.target_state,
            risk_policy_id=self.policy_for(self.current_state),
            reason_code=reason,
            changed=False,
            cancel_entries=cancel or self.current_state not in self.TRADING_STATES,
            neutralize=neutralize,
        )

    def to_dict(self) -> dict:
        return {
            "execution_state": self.current_state.value,
            "target_state": None if self.target_state is None else self.target_state.value,
            "execution_state_entered_market_ts": str(self.state_entered_market_ts),
            "transition_started_at": None if self.transition_started_at is None else str(self.transition_started_at),
            "halt_reason": self.halt_reason,
        }

    def import_state(self, payload: dict) -> None:
        self.current_state = ExecutionState(payload.get("execution_state", "WARMUP"))
        target = payload.get("target_state")
        self.target_state = None if target is None else ExecutionState(target)
        self.state_entered_market_ts = Decimal(str(payload.get("execution_state_entered_market_ts", "0")))
        transition = payload.get("transition_started_at")
        self.transition_started_at = None if transition is None else Decimal(str(transition))
        self.halt_reason = payload.get("halt_reason")
