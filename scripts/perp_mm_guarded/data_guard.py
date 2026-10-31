"""Deterministic market/account data-quality gate."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Iterable, Optional, Sequence


ZERO = Decimal("0")


class DataGuardState(str, Enum):
    HEALTHY = "HEALTHY"
    WARMUP = "WARMUP"
    DATA_HOLD = "DATA_HOLD"
    HALT = "HALT"


@dataclass(frozen=True)
class DataHealthInput:
    market_timestamp: Decimal
    candle_timestamps: Sequence[int]
    expected_interval_seconds: int
    history_count: int
    required_warmup_candles: int
    execution_price: Optional[Decimal]
    execution_price_timestamp: Optional[Decimal]
    indicator_values: Iterable[object] = field(default_factory=tuple)
    basis: Optional[Decimal] = None
    execution_connected: bool = True
    candle_source_connected: bool = True
    position_available: bool = True
    balance_available: bool = True
    strategy_equity: Optional[Decimal] = None
    account_equity: Optional[Decimal] = None
    fees_available: bool = True
    order_reservations_reconciled: bool = True
    strategy_ledger_reconciled: bool = True
    account_risk_telemetry_available: bool = True


@dataclass(frozen=True)
class DataGuardDecision:
    state: DataGuardState
    reason_code: str
    healthy_observations: int


class DataQualityGuard:
    def __init__(self, config: object):
        self.config = config
        self.hold_started_at: Optional[Decimal] = None
        self.healthy_observations = 0
        self.basis_bad_candles = 0
        self.last_basis_candle_ts: Optional[int] = None

    @staticmethod
    def _finite(value: object) -> bool:
        try:
            return math.isfinite(float(value))
        except (TypeError, ValueError, OverflowError):
            return False

    def evaluate(self, observation: DataHealthInput) -> DataGuardDecision:
        now = observation.market_timestamp
        if not now.is_finite() or observation.expected_interval_seconds <= 0:
            return self._halt("INVALID_MARKET_TIME")

        timestamps = [int(timestamp) for timestamp in observation.candle_timestamps]
        candle_hold_reason: Optional[str] = None
        if timestamps:
            if len(timestamps) != len(set(timestamps)) or timestamps != sorted(timestamps):
                return self._halt("NON_MONOTONIC_OR_DUPLICATE_CANDLE")
            if any(
                current - previous != observation.expected_interval_seconds
                for previous, current in zip(timestamps, timestamps[1:])
            ):
                candle_hold_reason = "MISSING_CANDLE"
            latest_close = Decimal(timestamps[-1] + observation.expected_interval_seconds)
            next_expected_close = latest_close + Decimal(observation.expected_interval_seconds)
            close_grace = Decimal(str(getattr(self.config, "candle_close_grace_seconds", 90)))
            # Candle timestamps are OPEN times. The latest closed candle remains
            # current until the next candle is due; grace begins only then.
            if now > next_expected_close + close_grace:
                candle_hold_reason = "MISSING_OR_DELAYED_CANDLE"
        else:
            candle_hold_reason = "CANDLE_HISTORY_UNAVAILABLE"

        if not observation.position_available or not observation.balance_available:
            return self._halt("ACCOUNT_STATE_UNAVAILABLE")
        equities = (observation.strategy_equity, observation.account_equity)
        if any(value is None or not self._finite(value) or Decimal(str(value)) <= ZERO for value in equities):
            return self._halt("INVALID_EQUITY")
        if not observation.fees_available:
            return self._halt("FEE_SCHEMA_UNAVAILABLE")
        if any(not self._finite(value) for value in observation.indicator_values):
            return self._halt("INVALID_INDICATOR")

        if observation.execution_price is None or observation.execution_price_timestamp is None:
            return self._hold(now, "EXECUTION_PRICE_UNAVAILABLE", short_timeout=True)
        if not observation.execution_price.is_finite() or observation.execution_price <= ZERO:
            return self._halt("INVALID_EXECUTION_PRICE")
        price_age = now - observation.execution_price_timestamp
        stale_seconds = Decimal(str(getattr(self.config, "execution_price_stale_seconds", 10)))
        halt_seconds = Decimal(str(getattr(self.config, "execution_data_halt_seconds", 30)))
        if price_age > halt_seconds:
            return self._halt("EXECUTION_PRICE_STALE_TIMEOUT")
        if price_age > stale_seconds:
            return self._hold(now, "EXECUTION_PRICE_STALE", short_timeout=True)

        if not observation.execution_connected:
            return self._hold(now, "EXECUTION_CONNECTOR_DISCONNECTED", short_timeout=True)
        if not observation.candle_source_connected:
            return self._hold(now, "CANDLE_SOURCE_DISCONNECTED")
        if not observation.order_reservations_reconciled:
            return self._hold(now, "ORDER_RESERVATION_MISMATCH", short_timeout=True)
        if not observation.strategy_ledger_reconciled:
            return self._hold(now, "STRATEGY_LEDGER_UNAVAILABLE")
        if not observation.account_risk_telemetry_available:
            return self._hold(now, "ACCOUNT_RISK_TELEMETRY_UNAVAILABLE", short_timeout=True)
        if candle_hold_reason is not None:
            return self._hold(now, candle_hold_reason)

        if observation.basis is not None:
            if not observation.basis.is_finite():
                return self._halt("INVALID_BASIS")
            limit = Decimal(str(getattr(self.config, "basis_limit", "0.0030")))
            candle_ts = timestamps[-1] if timestamps else None
            if abs(observation.basis) > limit:
                if candle_ts != self.last_basis_candle_ts:
                    self.basis_bad_candles += 1
                    self.last_basis_candle_ts = candle_ts
                if self.basis_bad_candles >= int(getattr(self.config, "basis_halt_confirm_bars", 3)):
                    return self._halt("BASIS_DIVERGENCE_CONFIRMED")
                return self._hold(now, "BASIS_DIVERGENCE")
            self.basis_bad_candles = 0
            self.last_basis_candle_ts = candle_ts

        if observation.history_count < observation.required_warmup_candles:
            self.healthy_observations = 0
            return DataGuardDecision(DataGuardState.WARMUP, "INSUFFICIENT_HISTORY", 0)

        if self.hold_started_at is not None:
            self.healthy_observations += 1
            required = int(getattr(self.config, "healthy_observations_to_resume", 2))
            if self.healthy_observations < required:
                return DataGuardDecision(DataGuardState.DATA_HOLD, "RECOVERY_CONFIRMATION", self.healthy_observations)
            self.hold_started_at = None
            self.healthy_observations = 0
            return DataGuardDecision(DataGuardState.WARMUP, "DATA_RECOVERED_RECOMPUTE", required)
        return DataGuardDecision(DataGuardState.HEALTHY, "DATA_HEALTHY", 0)

    def report_unavailable(
        self,
        market_timestamp: Decimal,
        reason_code: str,
        short_timeout: bool = False,
    ) -> DataGuardDecision:
        """Route integration-level feed failures through the normal hold timer."""

        if not market_timestamp.is_finite():
            return self._halt("INVALID_MARKET_TIME")
        return self._hold(market_timestamp, reason_code, short_timeout=short_timeout)

    def _hold(self, now: Decimal, reason: str, short_timeout: bool = False) -> DataGuardDecision:
        if self.hold_started_at is None:
            self.hold_started_at = now
        self.healthy_observations = 0
        elapsed = now - self.hold_started_at
        timeout = Decimal(
            str(
                getattr(
                    self.config,
                    "execution_data_halt_seconds" if short_timeout else "data_hold_timeout",
                    30 if short_timeout else 900,
                )
            )
        )
        if elapsed >= timeout:
            return self._halt(f"{reason}_TIMEOUT")
        return DataGuardDecision(DataGuardState.DATA_HOLD, reason, 0)

    def _halt(self, reason: str) -> DataGuardDecision:
        self.healthy_observations = 0
        return DataGuardDecision(DataGuardState.HALT, reason, 0)

    def to_dict(self) -> dict:
        return {
            "hold_started_at": None if self.hold_started_at is None else str(self.hold_started_at),
            "healthy_observations": self.healthy_observations,
            "basis_bad_candles": self.basis_bad_candles,
            "last_basis_candle_ts": self.last_basis_candle_ts,
        }

    def import_state(self, payload: dict) -> None:
        raw_hold = payload.get("hold_started_at")
        self.hold_started_at = None if raw_hold is None else Decimal(str(raw_hold))
        self.healthy_observations = int(payload.get("healthy_observations", 0))
        self.basis_bad_candles = int(payload.get("basis_bad_candles", 0))
        self.last_basis_candle_ts = payload.get("last_basis_candle_ts")
