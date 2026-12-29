"""Persistent side-specific 1/5/15/30 second fill markout feedback."""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Dict, List, Optional


ZERO = Decimal("0")
HORIZONS = (1, 5, 15, 30)
WEIGHTS = {
    1: Decimal("0.10"),
    5: Decimal("0.40"),
    15: Decimal("0.30"),
    30: Decimal("0.20"),
}


class MarkoutError(ValueError):
    pass


class FillSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"

    @property
    def sign(self) -> Decimal:
        return Decimal("1") if self == FillSide.BUY else Decimal("-1")


@dataclass
class PendingMarkout:
    fill_id: str
    executor_id: str
    side: FillSide
    fill_price: Decimal
    fill_amount: Decimal
    fill_timestamp: Decimal
    captured_horizons: Dict[int, Decimal] = field(default_factory=dict)
    expires_at: Decimal = ZERO

    @property
    def remaining_horizons_seconds(self) -> List[int]:
        return [horizon for horizon in HORIZONS if horizon not in self.captured_horizons]

    def to_dict(self) -> dict:
        return {
            "fill_id": self.fill_id,
            "executor_id": self.executor_id,
            "side": self.side.value,
            "fill_price": str(self.fill_price),
            "fill_amount": str(self.fill_amount),
            "fill_timestamp": str(self.fill_timestamp),
            "captured_horizons": {str(key): str(value) for key, value in self.captured_horizons.items()},
            "remaining_horizons_seconds": self.remaining_horizons_seconds,
            "expires_at": str(self.expires_at),
        }

    @classmethod
    def from_dict(cls, payload: dict) -> "PendingMarkout":
        return cls(
            fill_id=payload["fill_id"],
            executor_id=payload.get("executor_id", ""),
            side=FillSide(payload["side"]),
            fill_price=Decimal(str(payload["fill_price"])),
            fill_amount=Decimal(str(payload["fill_amount"])),
            fill_timestamp=Decimal(str(payload["fill_timestamp"])),
            captured_horizons={int(k): Decimal(str(v)) for k, v in payload.get("captured_horizons", {}).items()},
            expires_at=Decimal(str(payload["expires_at"])),
        )


@dataclass(frozen=True)
class MarkoutMultipliers:
    spread: Decimal = Decimal("1")
    size: Decimal = Decimal("1")
    cooldown: Decimal = Decimal("1")


@dataclass(frozen=True)
class MidPriceObservation:
    timestamp: Decimal
    price: Decimal

    def to_dict(self) -> dict:
        return {"timestamp": str(self.timestamp), "price": str(self.price)}

    @classmethod
    def from_dict(cls, payload: dict) -> "MidPriceObservation":
        return cls(
            timestamp=Decimal(str(payload["timestamp"])),
            price=Decimal(str(payload["price"])),
        )


@dataclass
class MarkoutTracker:
    alpha: Decimal = Decimal("0.10")
    min_samples: int = 20
    capture_tolerance_seconds: Decimal = Decimal("0.5")
    weight_1s: Decimal = Decimal("0.10")
    weight_5s: Decimal = Decimal("0.40")
    weight_15s: Decimal = Decimal("0.30")
    weight_30s: Decimal = Decimal("0.20")
    deadzone: Decimal = Decimal("2")
    spread_slope: Decimal = Decimal("5")
    size_slope: Decimal = Decimal("10")
    cooldown_slope: Decimal = Decimal("5")
    spread_min: Decimal = Decimal("1")
    spread_max: Decimal = Decimal("2")
    size_min: Decimal = Decimal("0.25")
    size_max: Decimal = Decimal("1")
    cooldown_min: Decimal = Decimal("1")
    cooldown_max: Decimal = Decimal("3")
    buy_ewma: Optional[Decimal] = None
    sell_ewma: Optional[Decimal] = None
    buy_samples: int = 0
    sell_samples: int = 0
    pending: Dict[str, PendingMarkout] = field(default_factory=dict)
    completed_fill_ids: set[str] = field(default_factory=set)
    mid_price_buffer: List[MidPriceObservation] = field(default_factory=list)

    def __post_init__(self) -> None:
        if not self.alpha.is_finite() or not ZERO < self.alpha <= Decimal("1"):
            raise MarkoutError("alpha must be in (0, 1]")
        if self.min_samples <= 0 or self.capture_tolerance_seconds < ZERO:
            raise MarkoutError("sample count must be positive and tolerance non-negative")

    def add_fill(
        self,
        fill_id: str,
        executor_id: str,
        side: FillSide,
        fill_price: Decimal,
        fill_amount: Decimal,
        fill_timestamp: Decimal,
    ) -> None:
        if fill_id in self.pending or fill_id in self.completed_fill_ids:
            return
        values = (fill_price, fill_amount, fill_timestamp)
        if not all(value.is_finite() for value in values) or fill_price <= ZERO or fill_amount <= ZERO:
            raise MarkoutError("fill values must be finite and price/amount positive")
        self.pending[fill_id] = PendingMarkout(
            fill_id=fill_id,
            executor_id=executor_id,
            side=side,
            fill_price=fill_price,
            fill_amount=fill_amount,
            fill_timestamp=fill_timestamp,
            expires_at=fill_timestamp + Decimal(max(HORIZONS)) + self.capture_tolerance_seconds,
        )

    def capture_horizon(
        self,
        fill_id: str,
        horizon_seconds: int,
        mid_price: Decimal,
        observed_timestamp: Decimal,
    ) -> Optional[Decimal]:
        observation = self.pending.get(fill_id)
        if observation is None or horizon_seconds not in HORIZONS:
            return None
        if horizon_seconds in observation.captured_horizons:
            return None
        target = observation.fill_timestamp + Decimal(horizon_seconds)
        if abs(observed_timestamp - target) > self.capture_tolerance_seconds:
            return None
        if not mid_price.is_finite() or mid_price <= ZERO:
            raise MarkoutError("mid price must be finite and positive")
        markout = Decimal("10000") * observation.side.sign * (mid_price / observation.fill_price - Decimal("1"))
        observation.captured_horizons[horizon_seconds] = markout
        if not observation.remaining_horizons_seconds:
            weights = self._weights()
            aggregate = sum((weights[horizon] * observation.captured_horizons[horizon] for horizon in HORIZONS), ZERO)
            self._record_aggregate(observation.side, aggregate)
            self.completed_fill_ids.add(fill_id)
            del self.pending[fill_id]
            return aggregate
        return None

    def expire(self, market_timestamp: Decimal) -> List[str]:
        expired = [fill_id for fill_id, item in self.pending.items() if market_timestamp > item.expires_at]
        for fill_id in expired:
            del self.pending[fill_id]
        return expired

    def record_mid(self, market_timestamp: Decimal, mid_price: Decimal) -> None:
        if (
            not market_timestamp.is_finite()
            or not mid_price.is_finite()
            or market_timestamp < ZERO
            or mid_price <= ZERO
        ):
            raise MarkoutError("mid observation must have finite timestamp and positive price")
        observation = MidPriceObservation(market_timestamp, mid_price)
        if self.mid_price_buffer and self.mid_price_buffer[-1].timestamp == market_timestamp:
            self.mid_price_buffer[-1] = observation
        else:
            self.mid_price_buffer.append(observation)
            self.mid_price_buffer.sort(key=lambda item: item.timestamp)
        oldest_needed = min(
            (item.fill_timestamp for item in self.pending.values()),
            default=market_timestamp,
        ) - self.capture_tolerance_seconds
        self.mid_price_buffer = [
            item for item in self.mid_price_buffer if item.timestamp >= oldest_needed
        ]

    def capture_due(self, market_timestamp: Decimal) -> Dict[str, Decimal]:
        """Capture every due horizon from the persisted nearest-mid buffer."""

        completed: Dict[str, Decimal] = {}
        for fill_id, pending in list(self.pending.items()):
            for horizon in pending.remaining_horizons_seconds:
                target = pending.fill_timestamp + Decimal(horizon)
                if target > market_timestamp + self.capture_tolerance_seconds:
                    continue
                candidates = [
                    item
                    for item in self.mid_price_buffer
                    if abs(item.timestamp - target) <= self.capture_tolerance_seconds
                ]
                if not candidates:
                    continue
                nearest = min(candidates, key=lambda item: abs(item.timestamp - target))
                aggregate = self.capture_horizon(
                    fill_id,
                    horizon,
                    nearest.price,
                    nearest.timestamp,
                )
                if aggregate is not None:
                    completed[fill_id] = aggregate
                    break
        self.expire(market_timestamp)
        return completed

    def _record_aggregate(self, side: FillSide, markout: Decimal) -> None:
        if side == FillSide.BUY:
            self.buy_ewma = markout if self.buy_ewma is None else self.alpha * markout + (Decimal("1") - self.alpha) * self.buy_ewma
            self.buy_samples += 1
        else:
            self.sell_ewma = markout if self.sell_ewma is None else self.alpha * markout + (Decimal("1") - self.alpha) * self.sell_ewma
            self.sell_samples += 1

    def multipliers(self, side: FillSide) -> MarkoutMultipliers:
        markout = self.buy_ewma if side == FillSide.BUY else self.sell_ewma
        samples = self.buy_samples if side == FillSide.BUY else self.sell_samples
        if markout is None or samples < self.min_samples or markout >= -self.deadzone:
            return MarkoutMultipliers()
        adverse_excess = -markout - self.deadzone
        spread = min(self.spread_max, max(self.spread_min, self.spread_min + adverse_excess / self.spread_slope))
        size = min(self.size_max, max(self.size_min, self.size_max - adverse_excess / self.size_slope))
        cooldown = min(
            self.cooldown_max,
            max(self.cooldown_min, self.cooldown_min + adverse_excess / self.cooldown_slope),
        )
        return MarkoutMultipliers(spread=spread, size=size, cooldown=cooldown)

    def _weights(self) -> Dict[int, Decimal]:
        raw = {1: self.weight_1s, 5: self.weight_5s, 15: self.weight_15s, 30: self.weight_30s}
        total = sum(raw.values(), ZERO)
        if total <= ZERO:
            return dict(WEIGHTS)
        return {horizon: weight / total for horizon, weight in raw.items()}

    def to_dict(self) -> dict:
        return {
            "alpha": str(self.alpha),
            "min_samples": self.min_samples,
            "capture_tolerance_seconds": str(self.capture_tolerance_seconds),
            "markout_buy_ewma": None if self.buy_ewma is None else str(self.buy_ewma),
            "markout_sell_ewma": None if self.sell_ewma is None else str(self.sell_ewma),
            "markout_buy_samples": self.buy_samples,
            "markout_sell_samples": self.sell_samples,
            "pending_markout_observations": [item.to_dict() for item in self.pending.values()],
            "completed_fill_ids": sorted(self.completed_fill_ids),
            "mid_price_buffer": [item.to_dict() for item in self.mid_price_buffer],
        }

    @classmethod
    def from_dict(cls, payload: dict) -> "MarkoutTracker":
        tracker = cls(
            alpha=Decimal(str(payload.get("alpha", "0.10"))),
            min_samples=int(payload.get("min_samples", 20)),
            capture_tolerance_seconds=Decimal(str(payload.get("capture_tolerance_seconds", "0.5"))),
            buy_ewma=None if payload.get("markout_buy_ewma") is None else Decimal(str(payload["markout_buy_ewma"])),
            sell_ewma=None if payload.get("markout_sell_ewma") is None else Decimal(str(payload["markout_sell_ewma"])),
            buy_samples=int(payload.get("markout_buy_samples", 0)),
            sell_samples=int(payload.get("markout_sell_samples", 0)),
            completed_fill_ids=set(payload.get("completed_fill_ids", [])),
        )
        tracker.pending = {
            item.fill_id: item
            for item in (
                PendingMarkout.from_dict(raw) for raw in payload.get("pending_markout_observations", [])
            )
        }
        tracker.mid_price_buffer = [
            MidPriceObservation.from_dict(item) for item in payload.get("mid_price_buffer", [])
        ]
        return tracker
