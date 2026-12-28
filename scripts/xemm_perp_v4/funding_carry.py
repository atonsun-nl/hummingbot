"""Funding-carry and margin-health helpers for entry/exit decisions."""

from decimal import Decimal
from typing import Dict, Optional, Tuple

from hummingbot.core.data_type.common import TradeType

from .config import XEMMPerpTieredScannerConfig
from .execution_math import is_lighter, venue_pair


class FundingCarryEngine:
    def __init__(self, config: XEMMPerpTieredScannerConfig, connectors: Dict):
        self.config = config
        self.connectors = connectors

    def _funding(self, connector_name: str, pair: str) -> Tuple[Decimal, Optional[float]]:
        connector = self.connectors.get(connector_name)
        if connector is None:
            return Decimal("0"), None
        try:
            info = connector.get_funding_info(venue_pair(connector_name, pair))
            return Decimal(str(info.rate)), float(info.next_funding_utc_timestamp)
        except Exception:
            return Decimal("0"), None

    def _interval_hours(self, connector_name: str) -> Decimal:
        if is_lighter(connector_name):
            return Decimal("1")
        if connector_name == self.config.maker_connector:
            return Decimal(str(self.config.maker_funding_interval_hours))
        return Decimal(str(self.config.taker_funding_interval_hours))

    def carry_bps(
        self, pair: str, long_connector: str, short_connector: str
    ) -> Decimal:
        horizon = Decimal(str(self.config.funding_hold_horizon_hours))
        long_rate, _ = self._funding(long_connector, pair)
        short_rate, _ = self._funding(short_connector, pair)
        long_periods = horizon / self._interval_hours(long_connector)
        short_periods = horizon / self._interval_hours(short_connector)
        # Positive rate is paid by longs and received by shorts.
        return (short_rate * short_periods - long_rate * long_periods) * Decimal("10000")

    def layout_carry_bps(
        self, pair: str, maker_connector: str, taker_connector: str, maker_side: TradeType
    ) -> Decimal:
        if maker_side == TradeType.BUY:
            return self.carry_bps(pair, maker_connector, taker_connector)
        return self.carry_bps(pair, taker_connector, maker_connector)

    def positive_settlement_imminent(
        self, pair: str, long_connector: str, short_connector: str, now: float
    ) -> bool:
        guard = float(self.config.funding_settlement_guard_sec)
        if guard <= 0:
            return False
        long_rate, long_next = self._funding(long_connector, pair)
        short_rate, short_next = self._funding(short_connector, pair)
        long_positive = long_rate < 0 and long_next is not None and 0 <= long_next - now <= guard
        short_positive = short_rate > 0 and short_next is not None and 0 <= short_next - now <= guard
        return long_positive or short_positive

    def margin_health(self, pair: str, *connector_names: str) -> Decimal:
        ratios = []
        for connector_name in connector_names:
            connector = self.connectors.get(connector_name)
            if connector is None:
                continue
            try:
                quote = venue_pair(connector_name, pair).rsplit("-", 1)[1]
                total = Decimal(str(connector.get_balance(quote)))
                available = Decimal(str(connector.get_available_balance(quote)))
                if total > 0:
                    ratios.append(max(Decimal("0"), min(Decimal("1"), available / total)))
            except Exception:
                continue
        return min(ratios) if ratios else Decimal("1")

    def exit_floor_bps(self, margin_health: Decimal, carry_bps: Decimal) -> Decimal:
        low = Decimal(str(self.config.funding_exit_floor_low_bps))
        full = Decimal(str(self.config.funding_exit_floor_full_bps))
        health = max(Decimal("0"), min(Decimal("1"), margin_health))
        return low + (full - low) * health + carry_bps
