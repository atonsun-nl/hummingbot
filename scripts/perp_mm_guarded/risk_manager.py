"""Hard-risk evaluation executed before every Ancient Finch trading decision."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .strategy_ledger import LedgerSnapshot


ZERO = Decimal("0")


def emergency_close_slippage_ok(
    reduction_side: str,
    anchor_price: Decimal,
    executable_price: Decimal,
    slippage_limit: Decimal,
) -> bool:
    """Check a fallback BUY/SELL close against its maker-stage anchor."""

    if not all(value.is_finite() for value in (anchor_price, executable_price, slippage_limit)):
        return False
    if anchor_price <= ZERO or executable_price <= ZERO or not ZERO <= slippage_limit < Decimal("1"):
        return False
    side = str(getattr(reduction_side, "value", reduction_side)).upper()
    if side == "SELL":
        return executable_price >= anchor_price * (Decimal("1") - slippage_limit)
    if side == "BUY":
        return executable_price <= anchor_price * (Decimal("1") + slippage_limit)
    return False


def risk_day_identifier(market_timestamp: Decimal, timezone_name: str) -> str:
    """Return the configured calendar risk day for a market timestamp."""

    if not market_timestamp.is_finite() or market_timestamp < ZERO:
        raise ValueError("market timestamp must be finite and non-negative")
    try:
        risk_timezone = ZoneInfo(timezone_name)
    except (ZoneInfoNotFoundError, ValueError, TypeError) as exc:
        raise ValueError(f"unknown risk day timezone: {timezone_name}") from exc
    instant = datetime.fromtimestamp(float(market_timestamp), tz=timezone.utc)
    return instant.astimezone(risk_timezone).date().isoformat()


@dataclass(frozen=True)
class AccountRiskSnapshot:
    raw_account_equity_quote: Decimal
    cumulative_net_external_cash_flows_quote: Decimal
    adjusted_equity_quote: Decimal
    equity_high_watermark_quote: Decimal
    drawdown_pct: Decimal


@dataclass(frozen=True)
class RiskDecision:
    halt: bool
    reason_code: str
    account: Optional[AccountRiskSnapshot]


class RiskManager:
    def __init__(self, config: object):
        self.config = config
        self.account_equity_high_watermark = ZERO

    def evaluate(
        self,
        *,
        strategy: LedgerSnapshot,
        raw_account_equity_quote: Decimal,
        cumulative_net_external_cash_flows_quote: Decimal = ZERO,
        total_strategy_exposure_quote: Decimal = ZERO,
        consecutive_order_failures: int = 0,
        margin_critical: bool = False,
        liquidation_distance_critical: bool = False,
    ) -> RiskDecision:
        values = (
            strategy.strategy_equity_quote,
            strategy.strategy_equity_high_watermark,
            strategy.start_of_day_strategy_equity_quote,
            raw_account_equity_quote,
            cumulative_net_external_cash_flows_quote,
            total_strategy_exposure_quote,
        )
        if not all(value.is_finite() for value in values):
            return RiskDecision(True, "INVALID_EQUITY_OR_RISK_INPUT", None)
        if (
            strategy.strategy_equity_quote <= ZERO
            or strategy.strategy_equity_high_watermark <= ZERO
            or strategy.start_of_day_strategy_equity_quote <= ZERO
            or raw_account_equity_quote <= ZERO
        ):
            return RiskDecision(True, "NON_POSITIVE_EQUITY", None)

        adjusted = raw_account_equity_quote - cumulative_net_external_cash_flows_quote
        if adjusted <= ZERO:
            return RiskDecision(True, "NON_POSITIVE_CASH_FLOW_ADJUSTED_ACCOUNT_EQUITY", None)
        self.account_equity_high_watermark = max(self.account_equity_high_watermark, adjusted)
        account_drawdown = (self.account_equity_high_watermark - adjusted) / self.account_equity_high_watermark
        account = AccountRiskSnapshot(
            raw_account_equity_quote=raw_account_equity_quote,
            cumulative_net_external_cash_flows_quote=cumulative_net_external_cash_flows_quote,
            adjusted_equity_quote=adjusted,
            equity_high_watermark_quote=self.account_equity_high_watermark,
            drawdown_pct=account_drawdown,
        )

        if margin_critical:
            return RiskDecision(True, "ACCOUNT_MARGIN_CRITICAL", account)
        if liquidation_distance_critical:
            return RiskDecision(True, "LIQUIDATION_DISTANCE_CRITICAL", account)

        daily_loss_limit_pct = Decimal(str(getattr(self.config, "daily_strategy_loss_limit_pct", "0.02")))
        daily_loss = -strategy.daily_strategy_net_pnl_quote
        if daily_loss >= strategy.start_of_day_strategy_equity_quote * daily_loss_limit_pct:
            return RiskDecision(True, "DAILY_STRATEGY_LOSS_LIMIT", account)

        strategy_drawdown_limit = Decimal(str(getattr(self.config, "strategy_drawdown_limit_pct", "0.05")))
        if strategy.strategy_drawdown_pct >= strategy_drawdown_limit:
            return RiskDecision(True, "STRATEGY_DRAWDOWN_LIMIT", account)

        account_drawdown_limit = Decimal(str(getattr(self.config, "account_emergency_drawdown_pct", "0.10")))
        if account_drawdown >= account_drawdown_limit:
            return RiskDecision(True, "ACCOUNT_EMERGENCY_DRAWDOWN", account)

        max_exposure_pct = Decimal(str(getattr(self.config, "max_strategy_exposure_pct", "0.15")))
        if abs(total_strategy_exposure_quote) > strategy.strategy_equity_quote * max_exposure_pct:
            return RiskDecision(True, "STRATEGY_EXPOSURE_LIMIT", account)

        max_failures = int(getattr(self.config, "max_consecutive_order_failures", 3))
        if consecutive_order_failures >= max_failures:
            return RiskDecision(True, "ORDER_FAILURE_LIMIT", account)
        return RiskDecision(False, "RISK_HEALTHY", account)

    def to_dict(self) -> dict:
        return {"account_equity_high_watermark": str(self.account_equity_high_watermark)}

    def import_state(self, payload: dict) -> None:
        value = Decimal(str(payload.get("account_equity_high_watermark", "0")))
        if not value.is_finite() or value < ZERO:
            raise ValueError("invalid account equity high watermark")
        self.account_equity_high_watermark = value
