"""
XEMM Perp Tiered Scanner v4 — Configuration & Constants.
"""

from decimal import Decimal
from typing import Dict, List, Set, Tuple, Union

from pydantic import Field, field_validator

from hummingbot.client.config.config_data_types import ClientFieldData
from hummingbot.core.data_type.common import PositionMode
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig
from hummingbot.strategy.strategy_v2_base import StrategyV2ConfigBase

# Profit bounds around target profitability in _build_executor_action
PROFIT_BOUND_LOWER_BPS = Decimal("0.001")  # 10 bps below target
PROFIT_BOUND_UPPER_BPS = Decimal("0.003")  # 30 bps above target


def parse_level_string(s: str) -> List[Tuple[Decimal, Decimal]]:
    levels: List[Tuple[Decimal, Decimal]] = []
    for part in s.split("-"):
        profit_str, amount_str = part.split(",")
        levels.append((Decimal(profit_str), Decimal(amount_str)))
    return sorted(levels, key=lambda x: x[0])


def is_perpetual_connector(connector_name: str) -> bool:
    return "perpetual" in connector_name.lower()


class XEMMPerpTieredScannerConfig(StrategyV2ConfigBase):
    # Live pilot limits; amounts are per venue, not a target to fill repeatedly.
    entries_enabled: bool = Field(default=True)
    cycle_notional_cap_quote: Decimal = Field(default=Decimal("15"), gt=0)
    min_close_profit_quote: Decimal = Field(default=Decimal("0.02"), ge=0)
    max_cycle_loss_quote: Decimal = Field(default=Decimal("0.20"), ge=0)
    max_completed_cycles: int = Field(default=3, ge=0)
    pilot_duration_sec: int = Field(default=1800, ge=0)
    pair_rotation_cooldown_sec: int = Field(default=60, ge=0)
    max_book_age_sec: float = Field(default=2.0, gt=0)
    require_account_fees: bool = Field(default=True)
    max_fee_age_sec: int = Field(default=900, gt=0)
    profit_market_close_enabled: bool = Field(default=True)
    script_file_name: str = Field(default="")
    candles_config: List[CandlesConfig] = Field(default_factory=list)
    controllers_config: List[str] = Field(default_factory=list)
    markets: Dict[str, Set[str]] = Field(default_factory=dict)

    # Fields to store discovered pairs
    discovered_pairs: Set[str] = Field(default_factory=set)
    rest_only_pairs: Set[str] = Field(default_factory=set)

    maker_connector: str = Field(
        default="kucoin_perpetual",
        client_data=ClientFieldData(
            prompt=lambda e: "Maker perpetual connector (limit orders): ",
            prompt_on_new=True,
        ))
    taker_connector: str = Field(
        default="binance_perpetual",
        client_data=ClientFieldData(
            prompt=lambda e: "Taker perpetual connector (hedge): ",
            prompt_on_new=True,
        ))
    auto_discover_pairs: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Auto-discover common perps across both exchanges (True/False): ",
            prompt_on_new=True,
        ))
    volume_filter_top_percentile: Decimal = Field(
        default=Decimal("0.15"), ge=0, le=1,
        client_data=ClientFieldData(
            prompt=lambda e: "Volume filter: remove TOP N% by volume (e.g. 0.15 for 15%): ",
            prompt_on_new=True,
        ))
    volume_filter_bottom_percentile: Decimal = Field(
        default=Decimal("0.20"), ge=0, le=1,
        client_data=ClientFieldData(
            prompt=lambda e: "Volume filter: remove BOTTOM N% by volume (e.g. 0.20 for 20%): ",
            prompt_on_new=True,
        ))
    scan_pairs: str = Field(
        default="",
        client_data=ClientFieldData(
            prompt=lambda e: "Extra WS-tier pairs to ADD to auto-discovered set (comma-separated, empty=none): ",
            prompt_on_new=True,
        ))
    rest_discovery_pairs: str = Field(
        default="",
        client_data=ClientFieldData(
            prompt=lambda e: "Extra REST-tier pairs to ADD to auto-discovered set (comma-separated, empty=none): ",
            prompt_on_new=True,
        ))
    excluded_pairs: str = Field(
        default="",
        client_data=ClientFieldData(
            prompt=lambda e: "Pairs to exclude from both tiers (comma-separated): ",
            prompt_on_new=True,
        ))
    max_ws_pairs: int = Field(
        default=200, gt=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Max pairs to register for WS subscriptions (exchange limit ~1000): ",
            prompt_on_new=True,
        ))
    leverage: int = Field(
        default=5, gt=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Leverage (e.g. 5 for 5x): ",
            prompt_on_new=True,
        ))
    position_mode: PositionMode = Field(
        default=PositionMode.HEDGE,
        client_data=ClientFieldData(
            prompt=lambda e: "Position mode (HEDGE/ONEWAY). Use ONEWAY with Lighter: ",
            prompt_on_new=True,
        ))
    margin_mode: str = Field(
        default="CROSS",
        client_data=ClientFieldData(
            prompt=lambda e: "Margin mode (CROSS/ISOLATED). Use CROSS with Lighter: ",
            prompt_on_new=True,
        ))
    total_amount_quote: Decimal = Field(
        default=Decimal("100"),
        client_data=ClientFieldData(
            prompt=lambda e: "Total portfolio MARGIN budget in quote (e.g. 100 USDT): ",
            prompt_on_new=True,
        ))
    budget_utilization: Decimal = Field(
        default=Decimal("0.9"),
        client_data=ClientFieldData(
            prompt=lambda e: "Fraction of budget committed (0.9 = 90%): ",
            prompt_on_new=True,
        ))
    buy_levels_targets_amount: str = Field(
        default="0.002,1-0.004,2-0.006,3",
        client_data=ClientFieldData(
            prompt=lambda e: "Buy levels 'NET_profit,weight' joined by '-': ",
            prompt_on_new=True,
        ))
    sell_levels_targets_amount: str = Field(
        default="0.002,1-0.004,2-0.006,3",
        client_data=ClientFieldData(
            prompt=lambda e: "Sell levels 'NET_profit,weight' joined by '-': ",
            prompt_on_new=True,
        ))
    maker_fee_pct: Decimal = Field(
        default=Decimal("0.0002"),
        client_data=ClientFieldData(
            prompt=lambda e: "Maker fee pct (0.0002 = 0.02%): ",
            prompt_on_new=True,
        ))
    taker_fee_pct: Decimal = Field(
        default=Decimal("0.0005"),
        client_data=ClientFieldData(
            prompt=lambda e: "Taker fee pct (0.0005 = 0.05%): ",
            prompt_on_new=True,
        ))
    slippage_buffer_pct: Decimal = Field(
        default=Decimal("0.0005"),
        client_data=ClientFieldData(
            prompt=lambda e: "Extra slippage buffer pct (0.0005 = 0.05%): ",
            prompt_on_new=True,
        ))
    partial_fill_hedge_enabled: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Hedge every maker partial fill immediately (True/False): ",
            prompt_on_new=False,
        ))
    maker_slice_min_notional_quote: Decimal = Field(
        default=Decimal("10"), gt=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Minimum maker child-order notional in quote: ",
            prompt_on_new=False,
        ))
    maker_slice_max_notional_quote: Decimal = Field(
        default=Decimal("50"), gt=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Maximum maker child-order notional in quote: ",
            prompt_on_new=False,
        ))
    taker_top_volume_fraction: Decimal = Field(
        default=Decimal("0.35"), gt=0, le=1,
        client_data=ClientFieldData(
            prompt=lambda e: "Max fraction of taker top-level volume per maker child order: ",
            prompt_on_new=False,
        ))
    max_partial_hedge_retries: int = Field(
        default=3, ge=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Retries for a failed partial-fill hedge: ",
            prompt_on_new=False,
        ))
    dynamic_resting_venue: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Evaluate both exchanges as the resting maker venue (True/False): ",
            prompt_on_new=False,
        ))
    poor_fill_edge_pct: Decimal = Field(
        default=Decimal("0"),
        client_data=ClientFieldData(
            prompt=lambda e: "Realized entry edge below this marks a resting venue as poor: ",
            prompt_on_new=False,
        ))
    resting_venue_cooldown_sec: int = Field(
        default=600, ge=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Seconds to avoid a resting venue after a poor fill: ",
            prompt_on_new=False,
        ))

    max_active_pairs: int = Field(
        default=4,
        client_data=ClientFieldData(
            prompt=lambda e: "Max pairs to trade simultaneously: ",
            prompt_on_new=True,
        ))
    scan_interval: int = Field(
        default=10, gt=0,
        client_data=ClientFieldData(
            prompt=lambda e: "WS-tier scan interval (seconds): ",
            prompt_on_new=True,
        ))
    rest_scan_interval: int = Field(
        default=30, gt=0,
        client_data=ClientFieldData(
            prompt=lambda e: "REST-tier poll interval (seconds). Higher = less API load: ",
            prompt_on_new=True,
        ))
    min_spread_to_switch: Decimal = Field(
        default=Decimal("0.001"),
        client_data=ClientFieldData(
            prompt=lambda e: "Min spread advantage to switch pairs (0.001 = 0.1%): ",
            prompt_on_new=True,
        ))
    min_holding_time: int = Field(
        default=0, ge=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Min holding time (sec) before checking close trigger: ",
            prompt_on_new=True,
        ))
    max_holding_time: int = Field(
        default=120,
        client_data=ClientFieldData(
            prompt=lambda e: "Soft max holding time (sec; never forces a loss unless explicitly enabled): ",
            prompt_on_new=True,
        ))
    min_close_profit_pct: Decimal = Field(
        default=Decimal("0.0003"),
        client_data=ClientFieldData(
            prompt=lambda e: "Min net profit pct to trigger LIMIT close (0.0003 = 0.03%): ",
            prompt_on_new=True,
        ))
    close_limit_tick_shift: int = Field(
        default=1, ge=0, le=5,
        client_data=ClientFieldData(
            prompt=lambda e: "Ticks to shift LIMIT close orders toward market (0=mid, 1-2 for HFT): ",
            prompt_on_new=True,
        ))
    close_order_timeout_sec: int = Field(
        default=15, ge=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Timeout (sec) to cancel unfilled LIMIT close orders (0=disable): ",
            prompt_on_new=True,
        ))
    max_close_requeue_attempts: int = Field(
        default=5, ge=1,
        client_data=ClientFieldData(
            prompt=lambda e: "Max LIMIT close requeues before pausing that close attempt: ",
            prompt_on_new=True,
        ))
    force_market_close_on_timeout: bool = Field(
        default=False,
        client_data=ClientFieldData(
            prompt=lambda e: "Allow soft holding timeout to force a MARKET close (False recommended): ",
            prompt_on_new=False,
        ))
    market_close_on_requeue_exhaustion: bool = Field(
        default=False,
        client_data=ClientFieldData(
            prompt=lambda e: "Escalate exhausted close-limit requeues to MARKET (False recommended): ",
            prompt_on_new=False,
        ))
    max_close_loss_pct: Decimal = Field(
        default=Decimal("0"), ge=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Emergency round-trip loss budget for MARKET close (0=disabled): ",
            prompt_on_new=False,
        ))
    funding_carry_enabled: bool = Field(
        default=False,
        client_data=ClientFieldData(
            prompt=lambda e: "Use funding carry and margin health in exit timing (True/False): ",
            prompt_on_new=False,
        ))
    min_funding_entry_carry_bps: Decimal = Field(default=Decimal("0"))
    funding_hold_horizon_hours: Decimal = Field(
        default=Decimal("8"), gt=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Funding carry horizon in hours: ",
            prompt_on_new=False,
        ))
    maker_funding_interval_hours: Decimal = Field(default=Decimal("8"), gt=0)
    taker_funding_interval_hours: Decimal = Field(default=Decimal("8"), gt=0)
    funding_urgent_carry_bps: Decimal = Field(default=Decimal("-2"))
    funding_settlement_guard_sec: int = Field(default=90, ge=0)
    funding_margin_floor_pct: Decimal = Field(default=Decimal("0.20"), ge=0, le=1)
    funding_exit_floor_full_bps: Decimal = Field(default=Decimal("-6"))
    funding_exit_floor_low_bps: Decimal = Field(default=Decimal("-16"))
    flatten_on_stop: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Close strategy positions with MARKET orders on stop: ",
            prompt_on_new=False,
        ))
    flatten_external_positions_on_stop: bool = Field(
        default=False,
        description="Also cancel external orders and close external positions. Use only on a dedicated account.",
    )
    # --- lead-lag gate on the close limit (see xemm-perp-bitget-binance-exit memory) -
    # Only POST the maker profit-limit when the lagging maker venue is mid-catch-up to
    # the leading taker venue, so the limit fills while the hedge sits still (non-
    # adverse). Sim (MEXC×BN, anti-sign L=10s/eps0.10%) lifts clean-close mean from
    # -0.027% to +0.061% at the same fill rate; flips the close to ~breakeven. Off by
    # default until confirmed on fresh live data.
    close_leadlag_gate_enabled: bool = Field(
        default=False,
        client_data=ClientFieldData(
            prompt=lambda e: "Gate the LIMIT close on the lead-lag signal (True/False): ",
            prompt_on_new=False,
        ))
    close_leadlag_lookback_sec: float = Field(
        default=10.0, ge=1.0,
        client_data=ClientFieldData(
            prompt=lambda e: "Lead-lag lookback window (sec) for the close gate: ",
            prompt_on_new=False,
        ))
    close_leadlag_eps: Decimal = Field(
        default=Decimal("0.0010"), ge=Decimal("0"),
        client_data=ClientFieldData(
            prompt=lambda e: "Lead-lag gap threshold (0.0010 = 0.10%): ",
            prompt_on_new=False,
        ))
    failed_setup_cooldown_sec: int = Field(
        default=300, ge=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Cooldown (sec) before retrying a pair that failed leverage/margin setup (300 = 5min): ",
            prompt_on_new=True,
        ))
    max_notional_imbalance_pct: Decimal = Field(
        default=Decimal("0.4"),
        client_data=ClientFieldData(
            prompt=lambda e: "Max BUY-vs-SELL imbalance per pair (0.4 = 40%): ",
            prompt_on_new=True,
        ))
    min_order_lifetime: int = Field(
        default=90,
        client_data=ClientFieldData(
            prompt=lambda e: "Cancel idle maker executor after N seconds (0 = never): ",
            prompt_on_new=True,
        ))
    taker_depth_check: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Pre-check taker order book depth via VWAP (True/False): ",
            prompt_on_new=True,
        ))
    max_mark_divergence_pct: Decimal = Field(
        default=Decimal("0.005"),
        client_data=ClientFieldData(
            prompt=lambda e: "Max mid-price divergence before pair is skipped (0.005 = 0.5%): ",
            prompt_on_new=True,
        ))
    hanging_hedge_alert_sec: int = Field(
        default=60,
        client_data=ClientFieldData(
            prompt=lambda e: "Seconds in SHUTTING_DOWN before CRITICAL alert: ",
            prompt_on_new=True,
        ))
    hanging_hedge_hard_timeout_sec: int = Field(
        default=300,
        client_data=ClientFieldData(
            prompt=lambda e: "Hard timeout (sec) for SHUTTING_DOWN -> pair QUARANTINED (0=disable): ",
            prompt_on_new=True,
        ))
    max_quarantines_per_hour: int = Field(
        default=3,
        client_data=ClientFieldData(
            prompt=lambda e: "Kill-switch: N quarantines in 1h -> halt all (0=disable): ",
            prompt_on_new=True,
        ))
    max_drawdown_pct: Decimal = Field(
        default=Decimal("0.05"),
        client_data=ClientFieldData(
            prompt=lambda e: "Max drawdown vs budget before halting (0.05 = 5%, 0=disable): ",
            prompt_on_new=True,
        ))
    perp_setup_validation_after_ticks: int = Field(
        default=10,
        client_data=ClientFieldData(
            prompt=lambda e: "Ticks before verifying position_mode + leverage (0=never): ",
            prompt_on_new=True,
        ))
    lazy_setup: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Lazy setup: only call set_leverage when a pair is activated, "
                             "not for all pairs at startup (True/False): ",
            prompt_on_new=True,
        ))
    auto_promote: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Auto-promote REST-tier pairs to trading when "
                             "they rank high -- uses REST pricing (True/False): ",
            prompt_on_new=True,
        ))

    @field_validator("position_mode", mode="before")
    @classmethod
    def validate_position_mode(cls, v: Union[str, PositionMode]) -> PositionMode:
        if isinstance(v, PositionMode):
            return v
        if isinstance(v, str):
            try:
                return PositionMode[v.upper()]
            except KeyError:
                raise ValueError(f"Invalid position_mode: {v}. Use HEDGE or ONEWAY.")
        raise ValueError(f"Invalid position_mode type: {type(v)}")

    @field_validator("total_amount_quote", mode="before")
    @classmethod
    def validate_total_amount_quote(cls, v) -> Decimal:
        d = Decimal(str(v))
        if d <= 0:
            raise ValueError("total_amount_quote must be positive")
        return d

    @field_validator("budget_utilization", mode="before")
    @classmethod
    def validate_budget_utilization(cls, v) -> Decimal:
        d = Decimal(str(v))
        if d <= 0 or d > 1:
            raise ValueError("budget_utilization must be in (0, 1]")
        return d

    @field_validator("buy_levels_targets_amount", "sell_levels_targets_amount", mode="before")
    @classmethod
    def validate_levels(cls, v):
        if isinstance(v, str):
            parts = v.split("-")
            for part in parts:
                vals = part.split(",")
                if len(vals) != 2:
                    raise ValueError(
                        f"Invalid level format: {part!r}. Expected 'net_profit,amount'"
                    )
                p = Decimal(vals[0])
                a = Decimal(vals[1])
                if p <= 0 or a <= 0:
                    raise ValueError(f"Level values must be positive: {part!r}")
        return v

    def parse_levels(self) -> Tuple[List[Tuple[Decimal, Decimal]], List[Tuple[Decimal, Decimal]]]:
        return (
            parse_level_string(self.buy_levels_targets_amount),
            parse_level_string(self.sell_levels_targets_amount),
        )

    def parse_scan_pairs(self) -> List[str]:
        raw = [p.strip().upper() for p in self.scan_pairs.split(",") if p.strip()]
        excluded = {p.strip().upper() for p in self.excluded_pairs.split(",") if p.strip()}
        return list(dict.fromkeys(p for p in raw if p not in excluded))

    def parse_rest_discovery_pairs(self) -> List[str]:
        raw = [p.strip().upper() for p in self.rest_discovery_pairs.split(",") if p.strip()]
        excluded = {p.strip().upper() for p in self.excluded_pairs.split(",") if p.strip()}
        ws_pairs = set(self.parse_scan_pairs())
        return list(dict.fromkeys(p for p in raw if p not in excluded and p not in ws_pairs))
