"""Bollinger location used only for grid depth, never for direction."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal
from typing import Sequence


class BollingerNotReady(ValueError):
    pass


class BollingerDataError(ValueError):
    pass


def _finite(value: object, name: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise BollingerDataError(f"{name} is not numeric") from exc
    if not math.isfinite(number):
        raise BollingerDataError(f"{name} is not finite")
    return number


def _to_decimal(value: float) -> Decimal:
    if not math.isfinite(value):
        raise BollingerDataError("non-finite bollinger component")
    return Decimal(str(value))


@dataclass(frozen=True)
class BollingerMetrics:
    middle: Decimal
    upper: Decimal
    lower: Decimal
    sigma: Decimal
    zscore: Decimal


def calculate_bollinger(
    closes: Sequence[object],
    length: int = 20,
    std: float | Decimal = 2,
    epsilon: float | Decimal = Decimal("1e-12"),
) -> BollingerMetrics:
    if length <= 0:
        raise BollingerDataError("bb length must be positive")
    values = [_finite(item, "close") for item in closes]
    if len(values) < length:
        raise BollingerNotReady(f"need {length} closes, got {len(values)}")
    window = values[-length:]
    middle = sum(window) / length
    variance = sum((item - middle) ** 2 for item in window) / length  # population, ddof=0
    sigma = math.sqrt(variance)
    if not all(math.isfinite(item) for item in (middle, variance, sigma)):
        raise BollingerDataError("bollinger components are not finite")
    std_mult = _finite(std, "bb_std")
    eps = _finite(epsilon, "bb_epsilon")
    if sigma <= eps:
        zscore = 0.0
    else:
        zscore = (window[-1] - middle) / sigma
    if not math.isfinite(zscore):
        raise BollingerDataError("zscore is not finite")
    return BollingerMetrics(
        middle=_to_decimal(middle),
        upper=_to_decimal(middle + std_mult * sigma),
        lower=_to_decimal(middle - std_mult * sigma),
        sigma=_to_decimal(sigma),
        zscore=_to_decimal(zscore),
    )
