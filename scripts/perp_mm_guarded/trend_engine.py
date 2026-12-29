"""Asymmetric volatility trend score for HIGH grid direction."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Dict, Mapping, Optional, Sequence

from .config import AncientFinchCoreConfig


class TrendNotReady(ValueError):
    pass


class TrendDataError(ValueError):
    pass


class TrendDirection(str):
    LONG = "LONG"
    SHORT = "SHORT"
    UNCERTAIN = "UNCERTAIN"


def _finite(value: object, name: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise TrendDataError(f"{name} is not numeric") from exc
    if not math.isfinite(number):
        raise TrendDataError(f"{name} is not finite")
    return number


def _to_decimal(value: float) -> Decimal:
    if not math.isfinite(value):
        raise TrendDataError("non-finite trend component")
    return Decimal(str(value))


@dataclass
class TrendMetrics:
    score: Decimal
    asymmetry: Decimal
    signed_efficiency: Decimal
    direction: str
    confirmed_direction: str


class TrendEngine:
    def __init__(
        self,
        config: AncientFinchCoreConfig,
        state: Optional[Mapping[str, Any]] = None,
    ) -> None:
        self.config = config
        self.long_counter = 0
        self.short_counter = 0
        self.last_candle_ts: Optional[int] = None
        self.confirmed_direction = TrendDirection.UNCERTAIN
        if state is not None:
            self.import_state(state)

    def export_state(self) -> Dict[str, Any]:
        return {
            "long_counter": self.long_counter,
            "short_counter": self.short_counter,
            "last_candle_ts": self.last_candle_ts,
            "confirmed_direction": self.confirmed_direction,
        }

    def import_state(self, state: Mapping[str, Any]) -> None:
        self.long_counter = int(state.get("long_counter", 0))
        self.short_counter = int(state.get("short_counter", 0))
        self.last_candle_ts = state.get("last_candle_ts")
        self.confirmed_direction = str(state.get("confirmed_direction", TrendDirection.UNCERTAIN))

    def calculate(self, closes: Sequence[object]) -> TrendMetrics:
        values = [_finite(item, "close") for item in closes]
        lookback = self.config.trend_lookback
        if len(values) < lookback + 1:
            raise TrendNotReady(f"need {lookback + 1} closes, got {len(values)}")
        window = values[-(lookback + 1):]
        returns = []
        path = 0.0
        for prev, current in zip(window[:-1], window[1:]):
            if prev <= 0 or current <= 0:
                raise TrendDataError("closes must be positive for log returns")
            returns.append(math.log(current / prev))
            path += abs(current - prev)
        up_sq = [max(ret, 0.0) ** 2 for ret in returns]
        down_sq = [min(ret, 0.0) ** 2 for ret in returns]
        up_energy = math.sqrt(sum(up_sq) / len(up_sq))
        down_energy = math.sqrt(sum(down_sq) / len(down_sq))
        eps = float(self.config.trend_epsilon)
        asymmetry = (up_energy - down_energy) / (up_energy + down_energy + eps)
        signed_efficiency = (window[-1] - window[0]) / max(path, eps)
        asymmetry_weight = float(self.config.trend_asymmetry_weight)
        efficiency_weight = float(self.config.trend_efficiency_weight)
        weight_sum = asymmetry_weight + efficiency_weight
        score = (asymmetry_weight * asymmetry + efficiency_weight * signed_efficiency) / weight_sum
        score = max(-1.0, min(1.0, score))
        if not all(math.isfinite(item) for item in (score, asymmetry, signed_efficiency)):
            raise TrendDataError("trend components are not finite")
        direction = self._instant_direction(_to_decimal(score))
        return TrendMetrics(
            score=_to_decimal(score),
            asymmetry=_to_decimal(asymmetry),
            signed_efficiency=_to_decimal(signed_efficiency),
            direction=direction,
            confirmed_direction=self.confirmed_direction,
        )

    def update_confirmation(self, score: Decimal | float, candle_ts: int) -> str:
        if self.last_candle_ts == candle_ts:
            return self.confirmed_direction
        if self.last_candle_ts is not None and candle_ts < self.last_candle_ts:
            raise TrendDataError("candle timestamps must be non-decreasing")
        numeric = score if isinstance(score, Decimal) else _to_decimal(_finite(score, "score"))
        threshold = self.config.trend_threshold
        if numeric >= threshold:
            self.long_counter += 1
            self.short_counter = 0
        elif numeric <= -threshold:
            self.short_counter += 1
            self.long_counter = 0
        else:
            self.long_counter = 0
            self.short_counter = 0
            self.confirmed_direction = TrendDirection.UNCERTAIN
        if self.long_counter >= self.config.trend_confirm_bars:
            self.confirmed_direction = TrendDirection.LONG
        elif self.short_counter >= self.config.trend_confirm_bars:
            self.confirmed_direction = TrendDirection.SHORT
        self.last_candle_ts = candle_ts
        return self.confirmed_direction

    def _instant_direction(self, score: Decimal) -> str:
        if score >= self.config.trend_threshold:
            return TrendDirection.LONG
        if score <= -self.config.trend_threshold:
            return TrendDirection.SHORT
        return TrendDirection.UNCERTAIN
