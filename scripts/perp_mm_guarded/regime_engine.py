"""Stateful NATR regime engine (Wilder ATR, hysteresis, no look-ahead)."""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from decimal import Decimal
from typing import Any, Dict, Mapping, Optional, Sequence

import numpy as np
import pandas as pd

from .config import AncientFinchCoreConfig, MarketRegime


class RegimeNotReady(ValueError):
    """Raised when the candle window is too short for a full-rank calculation."""


class RegimeDataError(ValueError):
    """Raised when candle inputs are missing, non-finite or inconsistent."""


def _finite_float(value: object, name: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise RegimeDataError(f"{name} is not numeric") from exc
    if not math.isfinite(number):
        raise RegimeDataError(f"{name} is not finite")
    return number


def _to_decimal(value: float) -> Decimal:
    if not math.isfinite(value):
        raise RegimeDataError("cannot convert non-finite value to Decimal")
    return Decimal(str(value))


@dataclass
class RegimeMetrics:
    candle_ts: int
    natr: Decimal
    vol_rank: Decimal
    vol_expansion: Decimal


@dataclass
class RegimeDecision:
    previous: Optional[MarketRegime]
    current: MarketRegime
    changed: bool
    reason_code: str
    candle_ts: int
    regime_age_bars: int
    low_entry_counter: int
    low_exit_counter: int
    high_entry_counter: int
    high_exit_counter: int
    metrics: RegimeMetrics
    min_state_satisfied: bool
    emergency_high: bool

    def as_dict(self) -> Dict[str, Any]:
        payload = asdict(self)
        payload["previous"] = None if self.previous is None else self.previous.value
        payload["current"] = self.current.value
        return payload


@dataclass
class RegimeState:
    current_regime: Optional[MarketRegime] = None
    last_processed_candle_ts: Optional[int] = None
    regime_entered_candle_ts: Optional[int] = None
    regime_age_bars: int = 0
    low_entry_counter: int = 0
    low_exit_counter: int = 0
    high_entry_counter: int = 0
    high_exit_counter: int = 0
    skip_min_state_once: bool = False
    last_decision: Optional[RegimeDecision] = None


def wilder_atr(high: np.ndarray, low: np.ndarray, close: np.ndarray, length: int) -> np.ndarray:
    n = len(close)
    tr = np.empty(n, dtype=float)
    tr[0] = high[0] - low[0]
    for i in range(1, n):
        tr[i] = max(high[i] - low[i], abs(high[i] - close[i - 1]), abs(low[i] - close[i - 1]))
    atr = np.full(n, np.nan, dtype=float)
    if n < length:
        return atr
    atr[length - 1] = float(np.mean(tr[:length]))
    for i in range(length, n):
        atr[i] = (atr[i - 1] * (length - 1) + tr[i]) / length
    return atr


def _percentile_rank(window: np.ndarray, current: float) -> float:
    return float(np.sum(window <= current) / len(window))


def incremental_regime_metrics(
    config: AncientFinchCoreConfig,
    *,
    candle_ts: int,
    high: object,
    low: object,
    close: object,
    previous_close: object,
    previous_wilder_atr: object,
    previous_natr_history: Sequence[object],
) -> tuple[RegimeMetrics, Decimal]:
    """Advance Wilder ATR and regime metrics from an exact checkpoint seed."""

    high_value = _finite_float(high, "high")
    low_value = _finite_float(low, "low")
    close_value = _finite_float(close, "close")
    previous_close_value = _finite_float(previous_close, "previous_close")
    previous_atr_value = _finite_float(previous_wilder_atr, "previous_wilder_atr")
    if min(high_value, low_value, close_value, previous_close_value) <= 0:
        raise RegimeDataError("incremental OHLC and previous close must be positive")
    if high_value < max(low_value, close_value) or low_value > close_value:
        raise RegimeDataError("incremental OHLC is inconsistent")
    if previous_atr_value < 0:
        raise RegimeDataError("previous Wilder ATR cannot be negative")
    history = np.asarray(
        [_finite_float(value, "previous_natr_history") for value in previous_natr_history],
        dtype=float,
    )
    required = max(config.regime_lookback, config.expansion_lookback)
    if len(history) < required:
        raise RegimeNotReady(f"need {required} checkpoint NATR values, got {len(history)}")
    if np.any(history < 0):
        raise RegimeDataError("checkpoint NATR history cannot be negative")

    true_range = max(
        high_value - low_value,
        abs(high_value - previous_close_value),
        abs(low_value - previous_close_value),
    )
    length = config.natr_length
    next_atr = (previous_atr_value * (length - 1) + true_range) / length
    current_natr = next_atr / close_value
    rank_window = history[-config.regime_lookback:]
    expansion_window = history[-config.expansion_lookback:]
    vol_rank = _percentile_rank(rank_window, current_natr)
    baseline = float(np.median(expansion_window))
    if current_natr == 0.0 and baseline == 0.0:
        expansion = 0.0
    else:
        expansion = current_natr / max(baseline, float(config.volatility_epsilon))
    if not all(math.isfinite(value) for value in (next_atr, current_natr, vol_rank, expansion)):
        raise RegimeDataError("incremental regime metrics are non-finite")
    return (
        RegimeMetrics(
            candle_ts=int(candle_ts),
            natr=_to_decimal(current_natr),
            vol_rank=_to_decimal(vol_rank),
            vol_expansion=_to_decimal(expansion),
        ),
        _to_decimal(next_atr),
    )


class RegimeEngine:
    def __init__(
        self,
        config: AncientFinchCoreConfig,
        state: Optional[Mapping[str, Any] | RegimeState] = None,
    ) -> None:
        self.config = config
        self._state = RegimeState()
        if state is not None:
            self.import_state(state)

    @property
    def last_decision(self) -> Optional[RegimeDecision]:
        """Return the exact decision carried by the current checkpoint."""

        return self._state.last_decision

    def export_state(self) -> Dict[str, Any]:
        state = self._state
        return {
            "current_regime": None if state.current_regime is None else state.current_regime.value,
            "last_processed_candle_ts": state.last_processed_candle_ts,
            "regime_entered_candle_ts": state.regime_entered_candle_ts,
            "regime_age_bars": state.regime_age_bars,
            "low_entry_counter": state.low_entry_counter,
            "low_exit_counter": state.low_exit_counter,
            "high_entry_counter": state.high_entry_counter,
            "high_exit_counter": state.high_exit_counter,
            "skip_min_state_once": state.skip_min_state_once,
            "last_decision": None if state.last_decision is None else state.last_decision.as_dict(),
        }

    def import_state(self, state: Mapping[str, Any] | RegimeState) -> None:
        if isinstance(state, RegimeState):
            self._state = state
            return
        regime = state.get("current_regime")
        last_decision = state.get("last_decision")
        parsed_decision = None
        if isinstance(last_decision, Mapping):
            metric_payload = last_decision.get("metrics", {})
            metrics = RegimeMetrics(
                candle_ts=int(metric_payload["candle_ts"]),
                natr=Decimal(str(metric_payload["natr"])),
                vol_rank=Decimal(str(metric_payload["vol_rank"])),
                vol_expansion=Decimal(str(metric_payload["vol_expansion"])),
            )
            previous = last_decision.get("previous")
            parsed_decision = RegimeDecision(
                previous=None if previous in (None, "") else MarketRegime(str(previous)),
                current=MarketRegime(str(last_decision["current"])),
                changed=bool(last_decision.get("changed", False)),
                reason_code=str(last_decision.get("reason_code", "RESTORED")),
                candle_ts=int(last_decision["candle_ts"]),
                regime_age_bars=int(last_decision.get("regime_age_bars", 0)),
                low_entry_counter=int(last_decision.get("low_entry_counter", 0)),
                low_exit_counter=int(last_decision.get("low_exit_counter", 0)),
                high_entry_counter=int(last_decision.get("high_entry_counter", 0)),
                high_exit_counter=int(last_decision.get("high_exit_counter", 0)),
                metrics=metrics,
                min_state_satisfied=bool(last_decision.get("min_state_satisfied", False)),
                emergency_high=bool(last_decision.get("emergency_high", False)),
            )
        self._state = RegimeState(
            current_regime=None if regime in (None, "") else MarketRegime(str(regime)),
            last_processed_candle_ts=state.get("last_processed_candle_ts"),
            regime_entered_candle_ts=state.get("regime_entered_candle_ts"),
            regime_age_bars=int(state.get("regime_age_bars", 0)),
            low_entry_counter=int(state.get("low_entry_counter", 0)),
            low_exit_counter=int(state.get("low_exit_counter", 0)),
            high_entry_counter=int(state.get("high_entry_counter", 0)),
            high_exit_counter=int(state.get("high_exit_counter", 0)),
            skip_min_state_once=bool(state.get("skip_min_state_once", False)),
            last_decision=parsed_decision,
        )

    def compute_metrics(self, candles: pd.DataFrame) -> RegimeMetrics:
        frame = self._normalize_candles(candles)
        if len(frame) < self.config.required_warmup_candles:
            raise RegimeNotReady(
                f"need {self.config.required_warmup_candles} closed candles, got {len(frame)}"
            )
        high = frame["high"].to_numpy(dtype=float)
        low = frame["low"].to_numpy(dtype=float)
        close = frame["close"].to_numpy(dtype=float)
        for name, array in (("high", high), ("low", low), ("close", close)):
            if not np.all(np.isfinite(array)):
                raise RegimeDataError(f"{name} contains non-finite values")
        if np.any(close == 0):
            raise RegimeDataError("close must be non-zero for NATR")

        atr = wilder_atr(high, low, close, self.config.natr_length)
        natr = atr / close
        usable = np.isfinite(natr)
        usable_idx = np.flatnonzero(usable)
        lookback = self.config.regime_lookback
        expansion_lookback = self.config.expansion_lookback
        if len(usable_idx) < lookback + 1:
            raise RegimeNotReady("partial-window percentile rank is forbidden")
        current_i = int(usable_idx[-1])
        previous = natr[usable][:-1]
        if len(previous) < lookback:
            raise RegimeNotReady("percentile window is incomplete")
        rank_window = previous[-lookback:]
        if len(rank_window) != lookback or not np.all(np.isfinite(rank_window)):
            raise RegimeNotReady("percentile window is incomplete")
        if len(previous) < expansion_lookback:
            raise RegimeNotReady("expansion window is incomplete")
        expansion_window = previous[-expansion_lookback:]
        current_natr = float(natr[current_i])
        if not math.isfinite(current_natr):
            raise RegimeDataError("NATR is not finite")
        vol_rank = _percentile_rank(rank_window, current_natr)
        baseline = float(np.median(expansion_window))
        if current_natr == 0.0 and baseline == 0.0:
            vol_expansion = 0.0
        else:
            vol_expansion = current_natr / max(baseline, float(self.config.volatility_epsilon))
        if not math.isfinite(vol_expansion):
            raise RegimeDataError("vol_expansion is not finite")
        candle_ts = int(frame["timestamp"].iloc[current_i])
        return RegimeMetrics(
            candle_ts=candle_ts,
            natr=_to_decimal(current_natr),
            vol_rank=_to_decimal(vol_rank),
            vol_expansion=_to_decimal(vol_expansion),
        )

    def update(self, metrics: RegimeMetrics) -> RegimeDecision:
        if self._state.last_processed_candle_ts == metrics.candle_ts and self._state.last_decision is not None:
            return self._state.last_decision
        if (
            self._state.last_processed_candle_ts is not None
            and metrics.candle_ts < self._state.last_processed_candle_ts
        ):
            raise RegimeDataError("candle timestamps must be non-decreasing")

        is_new = self._state.last_processed_candle_ts != metrics.candle_ts
        if self._state.current_regime is None:
            self._state.current_regime = MarketRegime.MEDIUM
            self._state.regime_entered_candle_ts = metrics.candle_ts
            self._state.regime_age_bars = 0
            self._state.skip_min_state_once = True

        if is_new:
            self._advance_counters(metrics)
            if self._state.last_processed_candle_ts is not None:
                self._state.regime_age_bars += 1

        decision = self._apply_transition(metrics)
        self._state.last_processed_candle_ts = metrics.candle_ts
        self._state.last_decision = decision
        return decision

    def initialize_from_warmup(self, metrics_sequence: Sequence[RegimeMetrics]) -> RegimeDecision:
        if not metrics_sequence:
            raise RegimeNotReady("warmup metrics sequence is empty")
        self._state = RegimeState()
        for metrics in metrics_sequence:
            self._advance_counters(metrics)
            self._state.last_processed_candle_ts = metrics.candle_ts
        last = metrics_sequence[-1]
        self._state.current_regime = MarketRegime.MEDIUM
        self._state.regime_entered_candle_ts = last.candle_ts
        self._state.regime_age_bars = 0
        self._state.skip_min_state_once = True
        decision = self._apply_transition(last)
        self._state.last_decision = decision
        return decision

    def _advance_counters(self, metrics: RegimeMetrics) -> None:
        cfg = self.config
        vol_rank = metrics.vol_rank
        expansion = metrics.vol_expansion
        low_entry = vol_rank <= cfg.low_enter_rank
        low_exit = vol_rank >= cfg.low_exit_rank
        high_entry = vol_rank >= cfg.high_enter_rank and expansion >= cfg.high_expansion_enter
        high_exit = vol_rank <= cfg.high_exit_rank and expansion <= cfg.high_expansion_exit
        self._state.low_entry_counter = self._state.low_entry_counter + 1 if low_entry else 0
        self._state.low_exit_counter = self._state.low_exit_counter + 1 if low_exit else 0
        self._state.high_entry_counter = self._state.high_entry_counter + 1 if high_entry else 0
        self._state.high_exit_counter = self._state.high_exit_counter + 1 if high_exit else 0

    def _apply_transition(self, metrics: RegimeMetrics) -> RegimeDecision:
        cfg = self.config
        previous = self._state.current_regime or MarketRegime.MEDIUM
        emergency = metrics.vol_rank >= cfg.emergency_high_rank
        skip_min = self._state.skip_min_state_once
        min_state = skip_min or self._state.regime_age_bars >= cfg.min_state_bars
        low_entry_ok = self._state.low_entry_counter >= cfg.low_confirm_bars
        low_exit_ok = self._state.low_exit_counter >= cfg.exit_confirm_bars
        high_entry_ok = self._state.high_entry_counter >= cfg.high_confirm_bars
        high_exit_ok = self._state.high_exit_counter >= cfg.exit_confirm_bars

        target = previous
        reason = "STAY"
        if previous == MarketRegime.LOW:
            if emergency:
                target, reason = MarketRegime.HIGH, "EMERGENCY_HIGH"
            elif high_entry_ok and min_state:
                target, reason = MarketRegime.HIGH, "HIGH_ENTRY_CONFIRMED"
            elif low_exit_ok and min_state:
                target, reason = MarketRegime.MEDIUM, "LOW_EXIT_CONFIRMED"
        elif previous == MarketRegime.HIGH:
            if low_entry_ok and min_state:
                target, reason = MarketRegime.LOW, "LOW_ENTRY_CONFIRMED"
            elif high_exit_ok and min_state:
                target, reason = MarketRegime.MEDIUM, "HIGH_EXIT_CONFIRMED"
        else:
            if emergency:
                target, reason = MarketRegime.HIGH, "EMERGENCY_HIGH"
            elif high_entry_ok and min_state:
                target, reason = MarketRegime.HIGH, "HIGH_ENTRY_CONFIRMED"
            elif low_entry_ok and min_state:
                target, reason = MarketRegime.LOW, "LOW_ENTRY_CONFIRMED"

        changed = target != previous
        if changed:
            self._state.current_regime = target
            self._state.regime_entered_candle_ts = metrics.candle_ts
            self._state.regime_age_bars = 0
            self._state.low_entry_counter = 0
            self._state.low_exit_counter = 0
            self._state.high_entry_counter = 0
            self._state.high_exit_counter = 0
        self._state.skip_min_state_once = False
        return RegimeDecision(
            previous=previous,
            current=target,
            changed=changed,
            reason_code=reason,
            candle_ts=metrics.candle_ts,
            regime_age_bars=self._state.regime_age_bars,
            low_entry_counter=self._state.low_entry_counter,
            low_exit_counter=self._state.low_exit_counter,
            high_entry_counter=self._state.high_entry_counter,
            high_exit_counter=self._state.high_exit_counter,
            metrics=metrics,
            min_state_satisfied=min_state,
            emergency_high=emergency,
        )

    def _normalize_candles(self, candles: pd.DataFrame) -> pd.DataFrame:
        if candles is None or candles.empty:
            raise RegimeNotReady("candle frame is empty")
        frame = candles.copy()
        if "timestamp" not in frame.columns:
            if isinstance(frame.index, pd.DatetimeIndex):
                frame = frame.reset_index()
                ts_col = frame.columns[0]
                frame["timestamp"] = (pd.to_datetime(frame[ts_col]).astype("int64") // 10**9)
            else:
                raise RegimeDataError("candles must include a timestamp column")
        required = ("open", "high", "low", "close")
        missing = [name for name in required if name not in frame.columns]
        if missing:
            raise RegimeDataError(f"candles missing columns: {missing}")
        frame = frame.sort_values("timestamp")
        timestamps = frame["timestamp"].to_numpy()
        if len(np.unique(timestamps)) != len(timestamps):
            raise RegimeDataError("duplicate candle timestamps")
        if np.any(np.diff(timestamps.astype(float)) < 0):
            raise RegimeDataError("non-monotonic candle timestamps")
        return frame.reset_index(drop=True)
