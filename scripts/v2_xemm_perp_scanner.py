"""
XEMM Perpetual Scanner
======================

Cross-exchange market making on *perpetual* markets.

Based on `scripts/v2_xemm_fast_scanner.py` (spot) with all perpetual-specific
plumbing wired in:

* A `PerpXEMMExecutor` subclass of the stock `XEMMExecutor` that
    - passes `PositionAction.OPEN` to every maker / taker order, and
    - validates balance with `PerpetualOrderCandidate` so leverage is
      correctly accounted for.
* The strategy swaps `"xemm_executor"` in the `ExecutorOrchestrator`'s
  executor-type map to point at `PerpXEMMExecutor`, so every
  `XEMMExecutorConfig` spawned by this script runs in perp mode.
* `apply_initial_setting()` sets position mode and leverage on both
  maker and taker perpetual connectors, for every pair in `scan_pairs`.
* `init_markets` refuses to start unless both connectors are perpetual.

The trading logic (spread ranking, fee/slippage-aware eligibility, multi
level ladders, hysteresis, pair rotation, imbalance cap) is identical to
the spot scanner.

Sizing model
------------

Sizing is driven by a single budget knob instead of per-level USDT amounts:

    total_notional = total_amount_quote * leverage * budget_utilization
    per_pair       = total_notional / max_active_pairs
    per_side       = per_pair / 2                    # BUY ladder + SELL ladder
    level_notional = per_side * (level_weight / sum(level_weights_on_that_side))

The numbers in `buy_levels_targets_amount` / `sell_levels_targets_amount` are
RELATIVE WEIGHTS. E.g. with `total_amount_quote = 100`, `leverage = 5`,
`budget_utilization = 0.9`, `max_active_pairs = 3`, and buy levels
`0.002,1-0.004,2-0.006,3`:

    total_notional = 100 * 5 * 0.9 = 450
    per_pair       = 450 / 3 = 150
    per_side       = 75
    sum_weights    = 6    -> L1=12.5$, L2=25$, L3=37.5$

So you control the whole portfolio size with `total_amount_quote` and just
the shape of the ladder with the weights.

IMPORTANT notes on perp XEMM:

* BUY-side and SELL-side executors on the same pair build opposite
  positions on each exchange (long from the BUY-side maker + short from
  the SELL-side maker on the *same* connector). This requires
  `PositionMode.HEDGE` on connectors that support it. Some connectors
  (e.g. hyperliquid_perpetual) only support ONEWAY - the script will
  fall back to ONEWAY automatically when HEDGE is rejected.
* Every order is tagged as `PositionAction.OPEN`. Positions are netted
  naturally as new offsetting executors run; we never explicitly CLOSE.
  If you want to wind the strategy down, first lower `max_active_pairs`
  to 0 so no new orders are placed, then close remaining positions
  manually from the exchange.

Risk / reliability controls layered on top of the spot logic:

* Live funding-rate diff is read from both venues and added to the
  per-pair cost (set `use_dynamic_funding=False` to fall back to the
  static `funding_rate_buffer_pct`).
* Mark-price divergence guard skips a pair when |maker_mid - taker_mid|
  exceeds `max_mark_divergence_pct` (stale/halted feeds).
* Taker order-book depth check: each level is rejected if the VWAP for
  the order size on the taker side would exceed `slippage_buffer_pct`.
* Notional imbalance cap (`max_notional_imbalance_pct`): per pair, the
  filled-USDT difference between BUY and SELL ladders cannot exceed a
  fraction of the per-pair budget.
* Hanging-hedge handling (two stages):
  - `hanging_hedge_alert_sec` - CRITICAL log + `!HEDGE` flag in status.
    Executor keeps trying to confirm the taker.
  - `hanging_hedge_hard_timeout_sec` - the PAIR is QUARANTINED:
    no new executors on it until the script is restarted. The
    open position is NOT auto-closed; operator must intervene manually
    so the strategy never double-fires close orders.
  - Kill-switch (`max_quarantines_per_hour`): if too many pairs get
    quarantined within a 1h sliding window, the strategy halts NEW
    orders on every pair (assumes a systemic connector / venue issue).
* Soft drawdown halt (`max_drawdown_pct`): when realized PnL drops
  below the threshold, we stop creating NEW executors but let existing
  ones complete naturally.
* Late perp-setup validation: after `perp_setup_validation_after_ticks`
  the strategy verifies that `position_mode` and `leverage` actually
  applied on both connectors and halts NEW orders on a mismatch.
"""

import asyncio
import logging
import os
import time
from decimal import Decimal
from typing import Dict, List, Optional, Set, Tuple, Union

from pydantic import Field, field_validator

from hummingbot.client.config.config_data_types import ClientFieldData
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import (
    OrderType,
    PositionAction,
    PositionMode,
    PriceType,
    TradeType,
)
from hummingbot.core.data_type.order_candidate import PerpetualOrderCandidate
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase
from hummingbot.strategy_v2.executors.data_types import ConnectorPair
from hummingbot.strategy_v2.executors.xemm_executor.data_types import XEMMExecutorConfig
from hummingbot.strategy_v2.executors.xemm_executor.xemm_executor import XEMMExecutor
from hummingbot.strategy_v2.models.base import RunnableStatus
from hummingbot.strategy_v2.models.executor_actions import (
    CreateExecutorAction,
    ExecutorAction,
    StopExecutorAction,
)
from hummingbot.strategy_v2.models.executors import CloseType, TrackedOrder


DEFAULT_SCAN_POOL = (
    "SOL-USDT,ADA-USDT,XRP-USDT,DOGE-USDT,TRX-USDT,LINK-USDT,DOT-USDT,"
    "AVAX-USDT,MATIC-USDT,LTC-USDT,ATOM-USDT,NEAR-USDT,APT-USDT,ARB-USDT,"
    "OP-USDT,SUI-USDT,FIL-USDT,SAND-USDT,AAVE-USDT,UNI-USDT"
)


# ---------------------------------------------------------------------------
# Perpetual XEMM executor
# ---------------------------------------------------------------------------
class PerpXEMMExecutor(XEMMExecutor):
    """
    XEMMExecutor that places every order with PositionAction.OPEN so it
    works on perpetual connectors (Bybit/OKX reject NIL; Binance/Bitget
    need the position side hint; HEDGE mode needs OPEN/CLOSE to disambiguate).

    Balance validation is done with `PerpetualOrderCandidate` so leverage
    is respected and we don't get spurious `INSUFFICIENT_BALANCE`.
    """

    @classmethod
    def logger(cls):
        if cls._logger is None:
            cls._logger = logging.getLogger(__name__)
        return cls._logger

    @property
    def filled_amount_quote(self) -> Decimal:
        """
        Stock XEMMExecutor returns 0 from the base ExecutorBase. We expose
        the real *maker* leg notional so the strategy can detect partial /
        full fills and compute notional imbalance.
        """
        if self.maker_order is None:
            return Decimal("0")
        try:
            executed_quote = self.maker_order.executed_amount_quote
            if executed_quote and executed_quote > 0:
                return executed_quote
            executed_base = self.maker_order.executed_amount_base or Decimal("0")
            avg_price = self.maker_order.average_executed_price or Decimal("0")
            return executed_base * avg_price
        except Exception:
            return Decimal("0")

    async def validate_sufficient_balance(self):
        mid_price = self.get_price(
            self.maker_connector, self.maker_trading_pair, price_type=PriceType.MidPrice
        )
        maker_leverage = self._get_leverage(self.maker_connector, self.maker_trading_pair)
        taker_leverage = self._get_leverage(self.taker_connector, self.taker_trading_pair)

        maker_candidate = PerpetualOrderCandidate(
            trading_pair=self.maker_trading_pair,
            is_maker=True,
            order_type=OrderType.LIMIT,
            order_side=self.maker_order_side,
            amount=self.config.order_amount,
            price=mid_price,
            leverage=Decimal(str(maker_leverage)),
            position_close=False,
        )
        taker_candidate = PerpetualOrderCandidate(
            trading_pair=self.taker_trading_pair,
            is_maker=False,
            order_type=OrderType.MARKET,
            order_side=self.taker_order_side,
            amount=self.config.order_amount,
            price=mid_price,
            leverage=Decimal(str(taker_leverage)),
            position_close=False,
        )
        maker_adj = self.adjust_order_candidates(self.maker_connector, [maker_candidate])[0]
        taker_adj = self.adjust_order_candidates(self.taker_connector, [taker_candidate])[0]
        if maker_adj.amount == Decimal("0") or taker_adj.amount == Decimal("0"):
            self.close_type = CloseType.INSUFFICIENT_BALANCE
            self.logger().error(
                f"Not enough margin to open PerpXEMM "
                f"({self.maker_connector} {self.maker_trading_pair} / "
                f"{self.taker_connector} {self.taker_trading_pair})."
            )
            self.stop()

    def _get_leverage(self, connector_name: str, trading_pair: str) -> int:
        connector = self.connectors.get(connector_name)
        if connector is None:
            return 1
        try:
            return int(connector.get_leverage(trading_pair))
        except Exception:
            return 1

    async def get_tx_cost_in_asset(
        self,
        exchange: str,
        trading_pair: str,
        is_buy: bool,
        order_amount: Decimal,
        asset: str,
        order_type: OrderType = OrderType.MARKET,
    ):
        """
        Perpetual connectors require `position_action` in get_fee().
        Stock XEMMExecutor omits it and crashes on PerpetualDerivativePyBase.
        """
        connector = self.connectors[exchange]
        if self.is_amm_connector(exchange=exchange):
            return await super().get_tx_cost_in_asset(
                exchange=exchange,
                trading_pair=trading_pair,
                is_buy=is_buy,
                order_amount=order_amount,
                asset=asset,
                order_type=order_type,
            )

        fee = connector.get_fee(
            base_currency=asset,
            quote_currency=trading_pair.split("-")[1],
            order_type=order_type,
            order_side=TradeType.BUY if is_buy else TradeType.SELL,
            position_action=PositionAction.OPEN,
            amount=order_amount,
            price=self._taker_result_price,
            is_maker=order_type.is_limit_type(),
        )
        return fee.fee_amount_in_token(
            trading_pair=trading_pair,
            price=self._taker_result_price,
            order_amount=order_amount,
            token=asset,
        )

    async def create_maker_order(self):
        order_id = self.place_order(
            connector_name=self.maker_connector,
            trading_pair=self.maker_trading_pair,
            order_type=OrderType.LIMIT,
            side=self.maker_order_side,
            amount=self.config.order_amount,
            position_action=PositionAction.OPEN,
            price=self._maker_target_price,
        )
        self.maker_order = TrackedOrder(order_id=order_id)
        self.logger().info(
            f"[PerpXEMM] Maker {self.maker_order_side.name} {self.maker_trading_pair} "
            f"@ {self._maker_target_price} on {self.maker_connector} (id={order_id})."
        )

    def place_taker_order(self):
        taker_order_id = self.place_order(
            connector_name=self.taker_connector,
            trading_pair=self.taker_trading_pair,
            order_type=OrderType.MARKET,
            side=self.taker_order_side,
            amount=self.config.order_amount,
            position_action=PositionAction.OPEN,
        )
        self.taker_order = TrackedOrder(order_id=taker_order_id)
        self.logger().info(
            f"[PerpXEMM] Taker {self.taker_order_side.name} {self.taker_trading_pair} "
            f"MKT on {self.taker_connector} (id={taker_order_id})."
        )

    def process_order_failed_event(self, _, market, event):
        """
        Override to detect margin-mode errors and stop retrying immediately.
        The stock XEMMExecutor clears maker_order and retries next tick,
        which causes an infinite spam loop when the margin mode is wrong.
        """
        margin_mode_errors = (
            "margin mode does not match",
            "marginMode",
            "330005",
        )
        err_msg = getattr(event, "error_message", "") or ""
        is_margin_error = any(tok in err_msg for tok in margin_mode_errors)

        if is_margin_error:
            self.close_type = CloseType.FAILED
            self.logger().error(
                f"[PerpXEMM] Order {event.order_id} failed with margin mode error: "
                f"{err_msg}. Stopping executor to prevent retry spam."
            )
            self.stop()
            return

        # Default behaviour: retry (same as parent)
        super().process_order_failed_event(_, market, event)

    def early_stop(self, keep_position: bool = False):
        # Same behaviour as parent; positions remain open by default because
        # on perp XEMM each executor opened a hedged pair on two exchanges.
        super().early_stop(keep_position=keep_position)


# ---------------------------------------------------------------------------
# Strategy config
# ---------------------------------------------------------------------------
class XEMMPerpScannerConfig(StrategyV2ConfigBase):
    script_file_name: str = Field(default_factory=lambda: os.path.basename(__file__))
    candles_config: List[CandlesConfig] = []
    controllers_config: List[str] = []
    markets: Dict[str, Set[str]] = {}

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
    scan_pairs: str = Field(
        default=DEFAULT_SCAN_POOL,
        client_data=ClientFieldData(
            prompt=lambda e: "Comma-separated list of pairs to scan and trade among: ",
            prompt_on_new=True,
        ))
    excluded_pairs: str = Field(
        default="",
        client_data=ClientFieldData(
            prompt=lambda e: "Pairs to exclude from scan_pairs (comma-separated) or empty: ",
            prompt_on_new=True,
        ))
    leverage: int = Field(
        default=5, gt=0,
        client_data=ClientFieldData(
            prompt=lambda e: "Leverage (e.g. 5 for 5x). Use low values for XEMM: ",
            prompt_on_new=True,
        ))
    position_mode: PositionMode = Field(
        default=PositionMode.HEDGE,
        client_data=ClientFieldData(
            prompt=lambda e: "Position mode (HEDGE/ONEWAY). HEDGE recommended for XEMM: ",
            prompt_on_new=True,
        ))
    margin_mode: str = Field(
        default="CROSS",
        client_data=ClientFieldData(
            prompt=lambda e: "Margin mode (CROSS/ISOLATED). CROSS recommended for XEMM: ",
            prompt_on_new=True,
        ))
    total_amount_quote: Decimal = Field(
        default=Decimal("100"),
        client_data=ClientFieldData(
            prompt=lambda e: "Total portfolio MARGIN budget the script may use, "
                             "in quote currency (e.g. 100 = 100 USDT). "
                             "Total notional = this * leverage: ",
            prompt_on_new=True,
        ))
    budget_utilization: Decimal = Field(
        default=Decimal("0.9"),
        client_data=ClientFieldData(
            prompt=lambda e: "Fraction of total_amount_quote actually committed "
                             "to open orders (0.9 = 90%, keeps 10% as safety buffer): ",
            prompt_on_new=True,
        ))
    buy_levels_targets_amount: str = Field(
        default="0.002,1-0.004,2-0.006,3",
        client_data=ClientFieldData(
            prompt=lambda e: "Buy levels 'NET_profit,weight' joined by '-'. "
                             "The second number is a RELATIVE WEIGHT; the actual USDT "
                             "amount per level is derived from total_amount_quote. "
                             "Example 0.002,1-0.004,2-0.006,3: ",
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
            prompt=lambda e: "Maker perp fee pct (0.0002 = 0.02%): ",
            prompt_on_new=True,
        ))
    taker_fee_pct: Decimal = Field(
        default=Decimal("0.0005"),
        client_data=ClientFieldData(
            prompt=lambda e: "Taker perp fee pct (0.0005 = 0.05%): ",
            prompt_on_new=True,
        ))
    slippage_buffer_pct: Decimal = Field(
        default=Decimal("0.0005"),
        client_data=ClientFieldData(
            prompt=lambda e: "Extra slippage buffer pct (0.0005 = 0.05%): ",
            prompt_on_new=True,
        ))
    funding_rate_buffer_pct: Decimal = Field(
        default=Decimal("0.0003"),
        client_data=ClientFieldData(
            prompt=lambda e: "Static fallback reserve pct for funding differential "
                             "(0.0003 = 0.03%). Used when live funding info is unavailable: ",
            prompt_on_new=True,
        ))
    use_dynamic_funding: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Use live funding rates from both venues instead of "
                             "static buffer (True/False): ",
            prompt_on_new=True,
        ))
    max_active_pairs: int = Field(
        default=5,
        client_data=ClientFieldData(
            prompt=lambda e: "Max pairs to trade simultaneously: ",
            prompt_on_new=True,
        ))
    scan_interval: int = Field(
        default=10,
        client_data=ClientFieldData(
            prompt=lambda e: "Scan interval in seconds: ",
            prompt_on_new=True,
        ))
    min_spread_to_switch: Decimal = Field(
        default=Decimal("0.0015"),
        client_data=ClientFieldData(
            prompt=lambda e: "Min spread advantage to switch pairs (0.0015 = 0.15%): ",
            prompt_on_new=True,
        ))
    min_holding_time: int = Field(
        default=120,
        client_data=ClientFieldData(
            prompt=lambda e: "Min holding time (sec) before a pair can be rotated out: ",
            prompt_on_new=True,
        ))
    max_notional_imbalance_pct: Decimal = Field(
        default=Decimal("0.4"),
        client_data=ClientFieldData(
            prompt=lambda e: "Max BUY-vs-SELL filled-notional imbalance per pair, "
                             "as a fraction of per-pair budget (0.4 = 40%): ",
            prompt_on_new=True,
        ))
    min_order_lifetime: int = Field(
        default=90,
        client_data=ClientFieldData(
            prompt=lambda e: "Cancel idle unfilled maker executor after N seconds (0 = never): ",
            prompt_on_new=True,
        ))
    taker_depth_check: bool = Field(
        default=True,
        client_data=ClientFieldData(
            prompt=lambda e: "Pre-check taker order book depth via VWAP "
                             "(skip level if expected slippage > slippage_buffer_pct): ",
            prompt_on_new=True,
        ))
    max_mark_divergence_pct: Decimal = Field(
        default=Decimal("0.005"),
        client_data=ClientFieldData(
            prompt=lambda e: "Max abs(maker_mid - taker_mid) / mid before pair is "
                             "treated as bad-data and skipped (0.005 = 0.5%): ",
            prompt_on_new=True,
        ))
    hanging_hedge_alert_sec: int = Field(
        default=60,
        client_data=ClientFieldData(
            prompt=lambda e: "Seconds an executor may sit in SHUTTING_DOWN (maker filled, "
                             "taker not done) before logging a CRITICAL alert: ",
            prompt_on_new=True,
        ))
    hanging_hedge_hard_timeout_sec: int = Field(
        default=300,
        client_data=ClientFieldData(
            prompt=lambda e: "Hard timeout (sec) for SHUTTING_DOWN executor. After "
                             "this the PAIR is QUARANTINED: no new orders on it until "
                             "restart. Position is NOT auto-closed - intervene manually. "
                             "0 = disable: ",
            prompt_on_new=True,
        ))
    max_quarantines_per_hour: int = Field(
        default=3,
        client_data=ClientFieldData(
            prompt=lambda e: "Kill-switch: if N pairs get QUARANTINED within 1 hour, "
                             "halt ALL new orders on every pair (system-wide problem). "
                             "0 = disable: ",
            prompt_on_new=True,
        ))
    max_drawdown_pct: Decimal = Field(
        default=Decimal("0.05"),
        client_data=ClientFieldData(
            prompt=lambda e: "Max drawdown vs total_amount_quote before NEW orders are "
                             "halted (0.05 = 5%). Existing executors complete normally. "
                             "Set 0 to disable: ",
            prompt_on_new=True,
        ))
    perp_setup_validation_after_ticks: int = Field(
        default=10,
        client_data=ClientFieldData(
            prompt=lambda e: "After how many ticks to verify position_mode + leverage "
                             "actually applied on both connectors. 0 = never: ",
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
            _parse_level_string(self.buy_levels_targets_amount),
            _parse_level_string(self.sell_levels_targets_amount),
        )

    def parse_scan_pairs(self) -> List[str]:
        raw = [p.strip().upper() for p in self.scan_pairs.split(",") if p.strip()]
        excluded = {p.strip().upper() for p in self.excluded_pairs.split(",") if p.strip()}
        return [p for p in raw if p not in excluded]


def _parse_level_string(s: str) -> List[Tuple[Decimal, Decimal]]:
    levels: List[Tuple[Decimal, Decimal]] = []
    for part in s.split("-"):
        profit_str, amount_str = part.split(",")
        levels.append((Decimal(profit_str), Decimal(amount_str)))
    return sorted(levels, key=lambda x: x[0])


# ---------------------------------------------------------------------------
# Strategy
# ---------------------------------------------------------------------------
class XEMMPerpScanner(StrategyV2Base):
    """
    XEMM Perpetual Scanner.

    Drop-in perp equivalent of `XEMMFastScanner`:
    * identical spread scan / ranking / rotation logic,
    * uses `PerpXEMMExecutor` so every maker & taker order is tagged
      `PositionAction.OPEN`,
    * applies position mode and leverage on both connectors at startup,
    * cost filter includes a funding-rate buffer.
    """

    @classmethod
    def init_markets(cls, config: XEMMPerpScannerConfig):
        if not cls._is_perpetual(config.maker_connector):
            raise ValueError(
                f"maker_connector {config.maker_connector!r} must be a perpetual connector "
                "(name must contain 'perpetual'). Use v2_xemm_fast_scanner.py for spot."
            )
        if not cls._is_perpetual(config.taker_connector):
            raise ValueError(
                f"taker_connector {config.taker_connector!r} must be a perpetual connector "
                "(name must contain 'perpetual'). Use v2_xemm_fast_scanner.py for spot."
            )
        pairs = set(config.parse_scan_pairs())
        if not pairs:
            raise ValueError("scan_pairs is empty - provide at least one trading pair")
        cls.markets = {
            config.maker_connector: pairs,
            config.taker_connector: pairs,
        }

    @staticmethod
    def _is_perpetual(connector_name: str) -> bool:
        return "perpetual" in connector_name.lower()

    def __init__(self, connectors: Dict[str, ConnectorBase], config: XEMMPerpScannerConfig):
        super().__init__(connectors, config)
        self.config: XEMMPerpScannerConfig = config

        # Redirect every `xemm_executor` spawned by this strategy to our
        # perp-aware subclass. Copy-on-write so other strategies are unaffected.
        self.executor_orchestrator._executor_mapping = {
            **self.executor_orchestrator._executor_mapping,
            "xemm_executor": PerpXEMMExecutor,
        }

        buy_levels, sell_levels = config.parse_levels()
        self._parsed_buy_levels: List[Tuple[Decimal, Decimal]] = buy_levels
        self._parsed_sell_levels: List[Tuple[Decimal, Decimal]] = sell_levels

        # Sum of level weights per side - used to convert weights into real
        # notional USDT per level, given total_amount_quote and leverage.
        self._buy_weight_sum: Decimal = sum(
            (w for _, w in buy_levels), start=Decimal("0")
        ) or Decimal("1")
        self._sell_weight_sum: Decimal = sum(
            (w for _, w in sell_levels), start=Decimal("0")
        ) or Decimal("1")

        self._scan_universe: List[str] = config.parse_scan_pairs()
        self._spread_ranking: List[Tuple[str, Decimal, Decimal, Decimal]] = []
        self._last_scan_ts: float = 0.0

        self._active_pairs: Set[str] = set()
        self._switching_pairs: Set[str] = set()
        self._pair_activated_ts: Dict[str, float] = {}
        self._pair_force_close_sent: Set[str] = set()

        self._initial_setting_applied: bool = False
        self._tick_counter: int = 0
        self._perp_setup_validated: bool = False
        self._perp_setup_failed: bool = False
        self._executor_shutting_down_since: Dict[str, float] = {}
        self._hanging_hedge_executor_ids: Set[str] = set()
        self._trading_halted: bool = False
        self._halt_reason: Optional[str] = None
        self._expected_position_modes: Dict[str, PositionMode] = {}
        # Consecutive order failure tracking.
        self._consecutive_order_failures: int = 0
        self._last_failure_ts: float = 0.0
        self._failure_spam_threshold: int = 5  # halt after this many in a row
        # Quarantine state: pair -> ts when it was quarantined.
        self._quarantined_pairs: Dict[str, float] = {}
        # Tracks executor ids that already triggered a quarantine so we
        # don't double-count.
        self._quarantined_executor_ids: Set[str] = set()
        # Sliding-window log of quarantine timestamps for the kill-switch.
        self._quarantine_events: List[float] = []

    # ---------------------------------------------------------- perp setup

    def apply_initial_setting(self):
        """
        Set position mode, leverage, and margin mode for every scan pair on
        both connectors.  Called once by StrategyV2Base.start().
        """
        pairs = self.config.parse_scan_pairs()
        for connector_name in (self.config.maker_connector, self.config.taker_connector):
            connector = self.connectors.get(connector_name)
            if connector is None:
                continue
            if not self.is_perpetual(connector_name):
                continue
            expected_mode = self.config.position_mode
            try:
                connector.set_position_mode(expected_mode)
            except Exception:
                if expected_mode != PositionMode.ONEWAY:
                    try:
                        connector.set_position_mode(PositionMode.ONEWAY)
                        expected_mode = PositionMode.ONEWAY
                        self.logger().warning(
                            f"{connector_name} does not support "
                            f"{self.config.position_mode.name}, using ONEWAY"
                        )
                    except Exception as e2:
                        self.logger().warning(
                            f"Could not set position mode on {connector_name}: {e2}"
                        )
                else:
                    self.logger().warning(
                        f"Could not set position mode on {connector_name}"
                    )
            self._expected_position_modes[connector_name] = expected_mode
            for pair in pairs:
                try:
                    connector.set_leverage(pair, self.config.leverage)
                except Exception as e:
                    self.logger().warning(
                        f"Could not set leverage {self.config.leverage}x on "
                        f"{connector_name} {pair}: {e}"
                    )
            try:
                if hasattr(connector, "set_margin_mode"):
                    mm_enum = self._resolve_margin_mode_enum(
                        connector, self.config.margin_mode
                    )
                    if mm_enum is not None:
                        asyncio.ensure_future(connector.set_margin_mode(mm_enum))
                    else:
                        self.logger().warning(
                            f"Could not resolve MarginMode enum for "
                            f"{connector_name}; skipping margin mode setup"
                        )
            except Exception as e:
                self.logger().warning(
                    f"Could not set margin mode on {connector_name}: {e}"
                )
        self._initial_setting_applied = True

    def _validate_perp_setup(self) -> None:
        """
        Several connectors apply set_position_mode / set_leverage
        asynchronously. If the request fails we don't notice at start-up.
        This runs once after N ticks and aborts the strategy if reality
        disagrees with config.
        """
        if self._perp_setup_validated or self._perp_setup_failed:
            return
        if self.config.perp_setup_validation_after_ticks <= 0:
            self._perp_setup_validated = True
            return
        if self._tick_counter < self.config.perp_setup_validation_after_ticks:
            return

        problems: List[str] = []
        for cn in (self.config.maker_connector, self.config.taker_connector):
            connector = self.connectors.get(cn)
            if connector is None:
                continue
            expected_mode = self._expected_position_modes.get(cn, self.config.position_mode)
            try:
                actual_mode = connector.position_mode
                if actual_mode != expected_mode:
                    problems.append(
                        f"{cn}: position_mode={actual_mode} expected={expected_mode}"
                    )
            except Exception as ex:
                problems.append(f"{cn}: cannot read position_mode ({ex})")

            if hasattr(connector, "margin_mode"):
                try:
                    actual_margin = connector.margin_mode
                    if actual_margin is not None and str(actual_margin.value) != self.config.margin_mode.upper():
                        problems.append(
                            f"{cn}: margin_mode={actual_margin.value}, "
                            f"expected={self.config.margin_mode.upper()}"
                        )
                except Exception:
                    pass

            for pair in self._scan_universe[:5]:
                try:
                    actual_lev = int(connector.get_leverage(pair))
                    if actual_lev != self.config.leverage:
                        problems.append(
                            f"{cn} {pair}: leverage={actual_lev}x "
                            f"expected={self.config.leverage}x"
                        )
                        break
                except Exception:
                    continue

        if problems:
            self._perp_setup_failed = True
            self._trading_halted = True
            self._halt_reason = "perp setup mismatch"
            for p in problems:
                self.logger().critical(f"[PERP SETUP] {p}")
            self.logger().critical(
                "[PERP SETUP] Halting NEW orders. Fix exchange-side configuration "
                "(margin mode / position mode / leverage) and restart the strategy."
            )
        else:
            self._perp_setup_validated = True
            self.logger().info(
                f"[PERP SETUP] Verified position_mode={self.config.position_mode.name} "
                f"and leverage={self.config.leverage}x on both connectors."
            )

    @staticmethod
    def _resolve_margin_mode_enum(connector, desired_mode: str):
        """Dynamically resolve the MarginMode enum from the connector's
        constants module.  Returns None if not found."""
        import importlib
        try:
            connector_module = type(connector).__module__
            pkg = connector_module.rsplit(".", 1)[0]
            mod_name = pkg.split(".")[-1]
            constants_path = f"{pkg}.{mod_name}_constants"
            mod = importlib.import_module(constants_path)
            mm_enum = getattr(mod, "MarginMode", None)
            if mm_enum is not None:
                return mm_enum[desired_mode.upper()]
        except Exception:
            pass
        return None

    # ---------------------------------------------------------------- spreads

    def _spread_floor(self) -> Decimal:
        min_buy = min(t[0] for t in self._parsed_buy_levels)
        min_sell = min(t[0] for t in self._parsed_sell_levels)
        return min(min_buy, min_sell)

    def _funding_cost_pct(
        self, trading_pair: Optional[str] = None, maker_side: Optional[TradeType] = None
    ) -> Decimal:
        """
        Per-period funding cost we must clear, in quote-pct of position
        notional. With a directional maker_side this returns the *signed*
        cost (positive = costs us); without it returns a conservative upper
        bound across BUY and SELL maker sides for the eligibility filter.

        Falls back to the static buffer if anything is missing.
        """
        static = self.config.funding_rate_buffer_pct
        if not self.config.use_dynamic_funding or trading_pair is None:
            return static
        try:
            mk = self.market_data_provider.get_funding_info(
                self.config.maker_connector, trading_pair
            )
            tk = self.market_data_provider.get_funding_info(
                self.config.taker_connector, trading_pair
            )
        except Exception:
            return static
        if mk is None or tk is None:
            return static
        try:
            mk_rate = Decimal(str(mk.rate or 0))
            tk_rate = Decimal(str(tk.rate or 0))
        except Exception:
            return static

        def _signed(side: TradeType) -> Decimal:
            # BUY maker = long maker / short taker -> we PAY mk_rate, RECEIVE tk_rate
            # SELL maker = short maker / long taker -> we RECEIVE mk_rate, PAY tk_rate
            if side == TradeType.BUY:
                return mk_rate - tk_rate
            return tk_rate - mk_rate

        if maker_side is not None:
            return max(Decimal("0"), _signed(maker_side))
        return max(_signed(TradeType.BUY), _signed(TradeType.SELL), Decimal("0"))

    def _cost_pct(
        self, trading_pair: Optional[str] = None, maker_side: Optional[TradeType] = None
    ) -> Decimal:
        """Expected round-trip cost (maker fee + taker fee + slippage + funding)."""
        return (
            self.config.maker_fee_pct
            + self.config.taker_fee_pct
            + self.config.slippage_buffer_pct
            + self._funding_cost_pct(trading_pair, maker_side)
        )

    def _min_eligible_raw_spread(self, trading_pair: Optional[str] = None) -> Decimal:
        return self._spread_floor() + self._cost_pct(trading_pair)

    def _calculate_spread(
        self, trading_pair: str
    ) -> Optional[Tuple[Decimal, Decimal, Decimal, Decimal]]:
        try:
            maker_mid = self.market_data_provider.get_price_by_type(
                self.config.maker_connector, trading_pair, PriceType.MidPrice
            )
            taker_mid = self.market_data_provider.get_price_by_type(
                self.config.taker_connector, trading_pair, PriceType.MidPrice
            )
            if maker_mid is None or taker_mid is None:
                return None
            if maker_mid <= 0 or taker_mid <= 0:
                return None

            # Mark-price divergence guard: if the two venues disagree by more
            # than X% it's almost always stale data / a thin book on one side
            # / a halt on the other. Trading into that yields fake spreads.
            divergence = abs(maker_mid - taker_mid) / maker_mid
            if divergence > self.config.max_mark_divergence_pct:
                self.logger().debug(
                    f"{trading_pair}: skipped, mid divergence "
                    f"{divergence * 100:.3f}% > "
                    f"{self.config.max_mark_divergence_pct * 100:.3f}%"
                )
                return None

            maker_ask = self.market_data_provider.get_price_by_type(
                self.config.maker_connector, trading_pair, PriceType.BestAsk
            )
            maker_bid = self.market_data_provider.get_price_by_type(
                self.config.maker_connector, trading_pair, PriceType.BestBid
            )
            taker_ask = self.market_data_provider.get_price_by_type(
                self.config.taker_connector, trading_pair, PriceType.BestAsk
            )
            taker_bid = self.market_data_provider.get_price_by_type(
                self.config.taker_connector, trading_pair, PriceType.BestBid
            )
            if any(p is None or p <= 0 for p in (maker_ask, maker_bid, taker_ask, taker_bid)):
                return None

            buy_spread = (taker_bid - maker_bid) / maker_mid
            sell_spread = (maker_ask - taker_ask) / maker_mid
            best_spread = max(buy_spread, sell_spread)
            return best_spread, buy_spread, sell_spread, maker_mid
        except Exception as e:
            self.logger().info(f"Could not calculate spread for {trading_pair}: {e}")
            return None

    # ------------------------------------------------------- taker depth check
    def _taker_depth_ok(
        self, trading_pair: str, maker_side: TradeType, amount_base: Decimal
    ) -> bool:
        """
        Estimate the taker-leg execution price via VWAP for `amount_base`,
        and require expected slippage from taker best bid/ask <= slippage_buffer_pct.
        BUY-side maker means the taker leg SELLS into bids, and vice versa.

        Slippage is measured from the best available price (best bid for sells,
        best ask for buys) so that only the depth impact beyond the spread is
        counted — not the spread itself.
        """
        if not self.config.taker_depth_check or amount_base <= 0:
            return True
        try:
            ob = self.market_data_provider.get_order_book(
                self.config.taker_connector, trading_pair
            )
            if ob is None:
                return True
            # BUY maker -> we open long on maker, hedge by SELLING on taker
            # SELL maker -> we open short on maker, hedge by BUYING on taker
            taker_is_buy = (maker_side == TradeType.SELL)
            ref_price_type = PriceType.BestAsk if taker_is_buy else PriceType.BestBid
            ref_price = self.market_data_provider.get_price_by_type(
                self.config.taker_connector, trading_pair, ref_price_type
            )
            if not ref_price or ref_price <= 0:
                return True
            res = ob.get_vwap_for_volume(taker_is_buy, float(amount_base))
            vwap = Decimal(str(res.result_price)) if res and res.result_price else Decimal("0")
            if vwap <= 0:
                self.logger().info(
                    f"{trading_pair}: taker book has no VWAP for {amount_base} base "
                    "- insufficient depth, skipping level."
                )
                return False
            slippage = abs(vwap - ref_price) / ref_price
            if slippage > self.config.slippage_buffer_pct:
                self.logger().info(
                    f"{trading_pair} {maker_side.name}: taker VWAP slippage "
                    f"{slippage * 100:.3f}% > buffer "
                    f"{self.config.slippage_buffer_pct * 100:.3f}% "
                    f"(amount={amount_base}, ref={ref_price_type.name}={ref_price}); skipping level."
                )
                return False
            return True
        except Exception as ex:
            self.logger().debug(
                f"_taker_depth_ok({trading_pair}) failed: {ex}; allowing order"
            )
            return True

    def _scan_and_rank_pairs(self) -> None:
        results: List[Tuple[str, Decimal, Decimal, Decimal]] = []
        skipped = 0
        for pair in self._scan_universe:
            data = self._calculate_spread(pair)
            if data is None:
                skipped += 1
                continue
            best, buy, sell, _ = data
            results.append((pair, best, buy, sell))
        results.sort(key=lambda x: x[1], reverse=True)
        self._spread_ranking = results
        min_eligible = self._min_eligible_raw_spread()
        cost = self._cost_pct()
        eligible = [(p, s) for p, s, _, _ in results if s >= min_eligible]
        self.logger().info(
            f"Scan: {len(results)}/{len(self._scan_universe)} pairs, "
            f"{len(eligible)} eligible (>= {min_eligible*100:.3f}%), "
            f"skipped {skipped}. "
            f"Cost breakdown: floor={self._spread_floor()*100:.3f}% "
            f"+ maker={self.config.maker_fee_pct*100:.3f}% "
            f"+ taker={self.config.taker_fee_pct*100:.3f}% "
            f"+ slip={self.config.slippage_buffer_pct*100:.3f}% "
            f"+ fund={self._funding_cost_pct()*100:.3f}% "
            f"= {min_eligible*100:.3f}%. Top: "
            + ", ".join(f"{p}={s*100:.3f}%" for p, s, _, _ in results[:3])
        )

    # --------------------------------------------------------------- routing

    def _get_top_pairs(self) -> List[str]:
        eligible = [
            (p, s)
            for p, s, _, _ in self._spread_ranking
            if s >= self._min_eligible_raw_spread(p)
            and p not in self._quarantined_pairs
        ]

        current_active = self._active_pairs - self._switching_pairs
        now = time.time()
        to_add: List[str] = []

        for pair, spread in eligible:
            if pair in current_active or pair in to_add:
                continue
            if len(current_active) + len(to_add) >= self.config.max_active_pairs:
                break

            if current_active:
                rank_map = {p: s for p, s, _, _ in self._spread_ranking}
                switchable = [
                    (cp, rank_map.get(cp, Decimal("-1")))
                    for cp in current_active
                    if now - self._pair_activated_ts.get(cp, 0) >= self.config.min_holding_time
                    and cp not in self._switching_pairs
                ]
                if not switchable:
                    break
                worst_pair, worst_spread = min(switchable, key=lambda x: x[1])
                if spread > worst_spread + self.config.min_spread_to_switch:
                    to_add.append(pair)
                    self._switching_pairs.add(worst_pair)
                else:
                    break
            else:
                to_add.append(pair)
        return to_add

    # --------------------------------------------------------------- helpers

    def _get_executors_for_pair(self, trading_pair: str):
        return self.filter_executors(
            executors=self.get_all_executors(),
            filter_func=lambda e: e.config.buying_market.trading_pair == trading_pair
            or e.config.selling_market.trading_pair == trading_pair,
        )

    def _get_active_executors_for_pair(self, trading_pair: str):
        return [e for e in self._get_executors_for_pair(trading_pair) if not e.is_done]

    def _get_active_buy_executors_by_level(self, trading_pair: str) -> Dict[Decimal, list]:
        result: Dict[Decimal, list] = {}
        actives = [
            e for e in self._get_active_executors_for_pair(trading_pair)
            if e.config.maker_side == TradeType.BUY
        ]
        for target_profit, _ in self._parsed_buy_levels:
            result[target_profit] = [
                e for e in actives if e.config.target_profitability == target_profit
            ]
        return result

    def _get_active_sell_executors_by_level(self, trading_pair: str) -> Dict[Decimal, list]:
        result: Dict[Decimal, list] = {}
        actives = [
            e for e in self._get_active_executors_for_pair(trading_pair)
            if e.config.maker_side == TradeType.SELL
        ]
        for target_profit, _ in self._parsed_sell_levels:
            result[target_profit] = [
                e for e in actives if e.config.target_profitability == target_profit
            ]
        return result

    @staticmethod
    def _executor_has_filled(e) -> bool:
        """
        True iff the maker leg has any fill. Two independent signals:
        * `filled_amount_quote` (we override it on PerpXEMMExecutor); and
        * status transitioned past RUNNING (XEMM goes to SHUTTING_DOWN
          the instant the maker order fully fills, then to TERMINATED).

        We OR them so we are robust to either signal lagging.
        """
        filled_qte = getattr(e, "filled_amount_quote", None) or Decimal("0")
        if filled_qte > 0:
            return True
        status = getattr(e, "status", None)
        if status == RunnableStatus.SHUTTING_DOWN:
            return True
        if status == RunnableStatus.TERMINATED and getattr(e, "close_type", None) == CloseType.COMPLETED:
            return True
        return False

    def _filled_notional(self, e) -> Decimal:
        """USD value actually filled on the maker leg of executor `e`."""
        v = getattr(e, "filled_amount_quote", None) or Decimal("0")
        return v if v > 0 else Decimal("0")

    def _stop_idle_executors(self, trading_pair: str) -> List[StopExecutorAction]:
        """Stop executors that have NO fill yet (safe to cancel maker order).

        Perp note: once the maker leg has filled, we already opened a position
        on the maker exchange - we leave the executor alive so its taker leg
        opens the offsetting short/long on the taker exchange. Otherwise the
        perp account is left one-sided.
        """
        return [
            StopExecutorAction(executor_id=e.id)
            for e in self._get_active_executors_for_pair(trading_pair)
            if not self._executor_has_filled(e)
        ]

    def _cancel_stale_idle_executors(self, trading_pair: str) -> List[StopExecutorAction]:
        if self.config.min_order_lifetime <= 0:
            return []
        actions: List[StopExecutorAction] = []
        for e in self._get_active_executors_for_pair(trading_pair):
            age = getattr(e, "age", None)
            if not age or age < self.config.min_order_lifetime:
                continue
            if self._executor_has_filled(e):
                continue
            self.logger().info(
                f"Cancelling stale idle executor {e.id[:8]} for {trading_pair} "
                f"(age={age:.0f}s)"
            )
            actions.append(StopExecutorAction(executor_id=e.id))
        return actions

    def _notional_imbalance(self, trading_pair: str) -> Decimal:
        """
        BUY-vs-SELL filled-notional imbalance for this pair, in quote currency.
        Counts ANY executor that has a fill on the maker leg (active or
        finished), so we never let one side run away while the other lags.

        Positive value means the BUY ladder built more long inventory than
        the SELL ladder hedged; negative is the opposite.
        """
        buy_filled = Decimal("0")
        sell_filled = Decimal("0")
        for e in self._get_executors_for_pair(trading_pair):
            if not self._executor_has_filled(e):
                continue
            v = self._filled_notional(e)
            if e.config.maker_side == TradeType.BUY:
                buy_filled += v
            else:
                sell_filled += v
        return buy_filled - sell_filled

    def _per_pair_notional_budget(self) -> Decimal:
        return self._total_notional_budget() / Decimal(max(1, self.config.max_active_pairs))

    def _imbalance_cap(self) -> Decimal:
        return self._per_pair_notional_budget() * self.config.max_notional_imbalance_pct

    # ------------------------------------------------- hanging hedge monitor
    def _monitor_hanging_hedges(self) -> None:
        """
        Two-stage protection for executors stuck in SHUTTING_DOWN
        (maker filled, taker hedge not confirmed):

        * After `hanging_hedge_alert_sec` -> CRITICAL alert in the log and
          a `!HEDGE` flag in the status display. Nothing else changes;
          the executor keeps trying to confirm the taker.
        * After `hanging_hedge_hard_timeout_sec` -> the pair is QUARANTINED:
          we never create new executors on it again until the script is
          restarted. The position is *not* auto-closed - the operator
          must inspect and close manually. We don't force-stop the
          executor either, so if the taker eventually confirms it can
          still finalise PnL.

        On top of that, if too many pairs get quarantined in a sliding
        1-hour window (`max_quarantines_per_hour`) the strategy enters
        a system-wide kill-switch (`_trading_halted`), assuming a
        connector / venue problem.
        """
        alert_th = max(1, int(self.config.hanging_hedge_alert_sec))
        hard_th = int(self.config.hanging_hedge_hard_timeout_sec or 0)
        now = time.time()
        live_ids: Set[str] = set()
        for e in self.get_all_executors():
            status = getattr(e, "status", None)
            if status != RunnableStatus.SHUTTING_DOWN:
                continue
            live_ids.add(e.id)
            since = self._executor_shutting_down_since.get(e.id)
            if since is None:
                self._executor_shutting_down_since[e.id] = now
                continue
            elapsed = now - since
            pair = e.config.buying_market.trading_pair
            side = e.config.maker_side.name
            filled = self._filled_notional(e)

            if elapsed >= alert_th and e.id not in self._hanging_hedge_executor_ids:
                self._hanging_hedge_executor_ids.add(e.id)
                self.logger().critical(
                    f"[HANGING HEDGE] executor={e.id[:8]} {pair} maker={side} "
                    f"in SHUTTING_DOWN for {elapsed:.0f}s - maker filled "
                    f"~${filled:.2f} but taker hedge not done. "
                    f"Inspect taker connector and close position manually if needed."
                )

            if (
                hard_th > 0
                and elapsed >= hard_th
                and e.id not in self._quarantined_executor_ids
            ):
                self._quarantined_executor_ids.add(e.id)
                self._quarantine_pair(pair, e, elapsed)

        # Cleanup state for executors that finished or were removed
        stale = [
            eid for eid in self._executor_shutting_down_since if eid not in live_ids
        ]
        for eid in stale:
            self._executor_shutting_down_since.pop(eid, None)
            self._hanging_hedge_executor_ids.discard(eid)
            self._quarantined_executor_ids.discard(eid)

    def _quarantine_pair(self, pair: str, executor, elapsed: float) -> None:
        now = time.time()
        if pair not in self._quarantined_pairs:
            self._quarantined_pairs[pair] = now
            self.logger().critical(
                f"[QUARANTINE] {pair} executor={executor.id[:8]} stuck "
                f"{elapsed:.0f}s > hard_timeout "
                f"{self.config.hanging_hedge_hard_timeout_sec}s. "
                f"NEW orders on this pair are disabled until restart. "
                f"Verify taker side manually and close the open position if needed."
            )
            self._active_pairs.discard(pair)
            self._switching_pairs.discard(pair)
            self._pair_force_close_sent.discard(pair)

        # Sliding 1h window
        self._quarantine_events.append(now)
        self._quarantine_events = [t for t in self._quarantine_events if now - t <= 3600]

        max_q = int(self.config.max_quarantines_per_hour or 0)
        if (
            max_q > 0
            and len(self._quarantine_events) >= max_q
            and not (self._trading_halted and self._halt_reason == "kill_switch")
        ):
            self._trading_halted = True
            self._halt_reason = "kill_switch"
            self.logger().critical(
                f"[KILL-SWITCH] {len(self._quarantine_events)} pair quarantines "
                f"within 1h >= {max_q}. Halting NEW orders on ALL pairs - "
                f"likely systemic connector / venue problem. Restart manually "
                f"after investigating logs."
            )

    # --------------------------------------------------- drawdown halt
    def _realized_pnl_quote(self) -> Decimal:
        total = Decimal("0")
        for e in self.get_all_executors():
            if not getattr(e, "is_done", False):
                continue
            v = getattr(e, "net_pnl_quote", None) or Decimal("0")
            try:
                total += Decimal(str(v))
            except Exception:
                continue
        return total

    def _check_drawdown(self) -> None:
        if self._trading_halted and self._halt_reason == "drawdown":
            return
        if self.config.max_drawdown_pct <= 0:
            return
        budget = self.config.total_amount_quote
        if budget <= 0:
            return
        pnl = self._realized_pnl_quote()
        threshold = -(budget * self.config.max_drawdown_pct)
        if pnl <= threshold:
            self._trading_halted = True
            self._halt_reason = "drawdown"
            self.logger().critical(
                f"[DRAWDOWN HALT] Realized PnL {pnl:+.2f} USDT <= "
                f"-{self.config.max_drawdown_pct * 100:.2f}% of "
                f"budget {budget:.2f} USDT. NEW orders halted; existing "
                f"executors will run to completion. Restart manually after review."
            )

    # ------------------------------------------ consecutive failure detection
    def _check_consecutive_order_failures(self) -> None:
        """
        Detect when orders keep failing in rapid succession (e.g. due to
        margin mode mismatch on the exchange) and halt new order creation.

        Counts executors that terminated with CloseType.FAILED and were
        created within the last 60 seconds.  If the count exceeds the
        threshold, halts all new orders.
        """
        if self._trading_halted:
            return
        now = time.time()
        recent_failures = 0
        for e in self.get_all_executors():
            if not getattr(e, "is_done", False):
                continue
            ct = getattr(e, "close_type", None)
            if ct != CloseType.FAILED:
                continue
            created = getattr(e.config, "timestamp", 0) or 0
            if now - created <= 60:
                recent_failures += 1

        if recent_failures >= self._failure_spam_threshold:
            self._trading_halted = True
            self._halt_reason = "order failures"
            self.logger().critical(
                f"[FAILURE HALT] {recent_failures} executors failed with "
                f"CloseType.FAILED within the last 60 seconds. "
                f"NEW orders halted. Check exchange margin mode / position mode "
                f"settings and restart the strategy."
            )

    # --------------------------------------------------------- on_tick logic

    def on_tick(self):
        if self._is_stop_triggered:
            return
        if not self.market_data_provider.ready:
            if self._tick_counter % 60 == 0:
                self.logger().warning(
                    "market_data_provider not ready — skipping tick. "
                    f"Connectors: maker={self.config.maker_connector}, taker={self.config.taker_connector}"
                )
            return
        self._tick_counter += 1
        self.update_executors_info()
        self._validate_perp_setup()
        self._monitor_hanging_hedges()
        self._check_drawdown()
        self._check_consecutive_order_failures()
        actions = self.determine_executor_actions()
        if actions:
            self.logger().info(f"on_tick: executing {len(actions)} executor action(s)")
        for action in actions:
            self.executor_orchestrator.execute_action(action)

    def determine_executor_actions(self) -> List[ExecutorAction]:
        executor_actions: List[ExecutorAction] = []
        now = time.time()

        if now - self._last_scan_ts >= self.config.scan_interval:
            self._scan_and_rank_pairs()
            self._last_scan_ts = now

            if not self._trading_halted:
                for new_pair in self._get_top_pairs():
                    self._active_pairs.add(new_pair)
                    self._pair_activated_ts[new_pair] = now
                    self._pair_force_close_sent.discard(new_pair)

            finished_switching: Set[str] = set()
            for pair in self._switching_pairs:
                if not self._get_active_executors_for_pair(pair):
                    finished_switching.add(pair)
                    self._active_pairs.discard(pair)
                    self._pair_force_close_sent.discard(pair)
            self._switching_pairs -= finished_switching

        imbalance_cap = self._imbalance_cap()

        for pair in list(self._active_pairs):
            spread_data = self._calculate_spread(pair)
            if spread_data is None:
                continue
            best_spread, buy_spread, sell_spread, mid_price = spread_data

            min_eligible = self._min_eligible_raw_spread(pair)
            if best_spread < min_eligible * Decimal("0.5"):
                executor_actions.extend(self._stop_idle_executors(pair))
                self._active_pairs.discard(pair)
                self._switching_pairs.discard(pair)
                self._pair_force_close_sent.discard(pair)
                continue

            if pair in self._switching_pairs:
                if pair not in self._pair_force_close_sent:
                    stop_acts = self._stop_idle_executors(pair)
                    if stop_acts:
                        self.logger().info(
                            f"Rotating out {pair}: cancelling {len(stop_acts)} idle executors"
                        )
                        executor_actions.extend(stop_acts)
                    self._pair_force_close_sent.add(pair)
                continue

            executor_actions.extend(self._cancel_stale_idle_executors(pair))

            # Halt of NEW orders. We still let stale-cancel and rotate-out
            # actions run above so positions can wind down naturally.
            if self._trading_halted:
                continue
            if pair in self._quarantined_pairs:
                continue

            notional_imbalance = self._notional_imbalance(pair)
            buy_cost = self._cost_pct(pair, TradeType.BUY)
            sell_cost = self._cost_pct(pair, TradeType.SELL)
            active_buy = self._get_active_buy_executors_by_level(pair)
            active_sell = self._get_active_sell_executors_by_level(pair)

            for target_profit, amount_quote in self._parsed_buy_levels:
                if active_buy.get(target_profit):
                    continue
                if notional_imbalance >= imbalance_cap:
                    break
                if buy_spread < target_profit + buy_cost:
                    continue
                level_notional = self._level_notional(TradeType.BUY, amount_quote)
                amount_base = level_notional / mid_price
                if not self._taker_depth_ok(pair, TradeType.BUY, amount_base):
                    continue
                executor_actions.append(
                    self._build_executor_action(
                        pair, mid_price, TradeType.BUY, target_profit,
                        amount_quote, amount_base,
                    )
                )

            for target_profit, amount_quote in self._parsed_sell_levels:
                if active_sell.get(target_profit):
                    continue
                if notional_imbalance <= -imbalance_cap:
                    break
                if sell_spread < target_profit + sell_cost:
                    continue
                level_notional = self._level_notional(TradeType.SELL, amount_quote)
                amount_base = level_notional / mid_price
                if not self._taker_depth_ok(pair, TradeType.SELL, amount_base):
                    continue
                executor_actions.append(
                    self._build_executor_action(
                        pair, mid_price, TradeType.SELL, target_profit,
                        amount_quote, amount_base,
                    )
                )

        return executor_actions

    # -------------------------------------------------------- executor build

    def _total_notional_budget(self) -> Decimal:
        """
        Total NOTIONAL capacity the script is allowed to open at any one
        time across ALL active pairs and sides, in quote currency.

            notional = total_margin * leverage * utilization
        """
        return (
            self.config.total_amount_quote
            * Decimal(self.config.leverage)
            * self.config.budget_utilization
        )

    def _level_notional(self, maker_side: TradeType, weight: Decimal) -> Decimal:
        """
        Convert a level weight into real quote notional for one order.

        Budget is split equally across `max_active_pairs` pairs, and then
        equally across the two sides (BUY ladder and SELL ladder) so both
        ladders together fully consume the per-pair budget and are delta-
        neutral by construction.
        """
        per_pair = self._total_notional_budget() / Decimal(self.config.max_active_pairs)
        per_side = per_pair / Decimal("2")
        weight_sum = (
            self._buy_weight_sum if maker_side == TradeType.BUY else self._sell_weight_sum
        )
        return per_side * (weight / weight_sum)

    def _build_executor_action(
        self,
        pair: str,
        mid_price: Decimal,
        maker_side: TradeType,
        target_profit: Decimal,
        amount_quote: Decimal,
        order_amount_base: Optional[Decimal] = None,
    ) -> CreateExecutorAction:
        min_profit = max(target_profit - Decimal("0.001"), Decimal("0"))
        max_profit = target_profit + Decimal("0.003")
        if order_amount_base is None:
            level_notional = self._level_notional(maker_side, amount_quote)
            order_amount_base = level_notional / mid_price

        if maker_side == TradeType.BUY:
            buying = ConnectorPair(
                connector_name=self.config.maker_connector, trading_pair=pair
            )
            selling = ConnectorPair(
                connector_name=self.config.taker_connector, trading_pair=pair
            )
        else:
            buying = ConnectorPair(
                connector_name=self.config.taker_connector, trading_pair=pair
            )
            selling = ConnectorPair(
                connector_name=self.config.maker_connector, trading_pair=pair
            )

        config = XEMMExecutorConfig(
            timestamp=self.current_timestamp,
            buying_market=buying,
            selling_market=selling,
            maker_side=maker_side,
            order_amount=order_amount_base,
            min_profitability=min_profit,
            target_profitability=target_profit,
            max_profitability=max_profit,
        )
        return CreateExecutorAction(executor_config=config)

    # ------------------------------------------------------------ formatting

    def format_status(self) -> str:
        original = super().format_status()
        lines: List[str] = []
        lines.append(f"\n{'=' * 80}")
        lines.append("  XEMM PERPETUAL SCANNER")
        lines.append(f"{'=' * 80}")
        lines.append(
            f"  Maker: {self.config.maker_connector} | Taker: {self.config.taker_connector}"
        )
        lines.append(
            f"  Leverage: {self.config.leverage}x | Position mode: {self.config.position_mode.value} "
            f"| Margin mode: {self.config.margin_mode}"
        )
        total_notional = self._total_notional_budget()
        per_pair = total_notional / Decimal(self.config.max_active_pairs)
        per_side = per_pair / Decimal("2")
        lines.append(
            f"  Budget: margin ${self.config.total_amount_quote:.2f} x "
            f"{self.config.leverage}x x {self.config.budget_utilization * 100:.0f}% util = "
            f"${total_notional:.2f} notional"
        )
        lines.append(
            f"  Per pair: ${per_pair:.2f} notional (BUY side ${per_side:.2f} + "
            f"SELL side ${per_side:.2f})"
        )
        lines.append(
            f"  Pool: {len(self._scan_universe)} | Active: "
            f"{', '.join(sorted(self._active_pairs)) or 'None'} | Max: {self.config.max_active_pairs}"
        )
        # Pool-wide costs: shows the static / fallback view (no pair context).
        lines.append(
            f"  Costs (mkr+tkr+slip+fund): {self._cost_pct() * 100:.3f}% | "
            f"Min eligible raw spread: {self._min_eligible_raw_spread() * 100:.3f}% | "
            f"Scan: {self.config.scan_interval}s | Hold: {self.config.min_holding_time}s"
        )

        # Risk / health row
        halt_str = (
            f"HALTED ({self._halt_reason})" if self._trading_halted else "OK"
        )
        setup_str = (
            "VALIDATED" if self._perp_setup_validated
            else ("FAILED" if self._perp_setup_failed else "pending")
        )
        realized = self._realized_pnl_quote()
        dd_threshold = -self.config.total_amount_quote * self.config.max_drawdown_pct
        lines.append(
            f"  Trading: {halt_str} | Perp setup: {setup_str} | "
            f"Realized PnL: {realized:+.4f} USDT (DD halt @ {dd_threshold:.2f}) | "
            f"Hanging hedges: {len(self._hanging_hedge_executor_ids)}"
        )
        lines.append(
            f"  Imbalance cap: ${self._imbalance_cap():.2f} per pair | "
            f"Mark-divergence cutoff: {self.config.max_mark_divergence_pct * 100:.3f}% | "
            f"Dynamic funding: {self.config.use_dynamic_funding}"
        )
        if self._quarantined_pairs or self._quarantine_events:
            now = time.time()
            recent_q = [t for t in self._quarantine_events if now - t <= 3600]
            q_pairs = ", ".join(sorted(self._quarantined_pairs)) or "-"
            lines.append(
                f"  QUARANTINED pairs ({len(self._quarantined_pairs)}): {q_pairs} | "
                f"Events last 1h: {len(recent_q)} / {self.config.max_quarantines_per_hour}"
            )

        lines.append("\n  BUY LEVELS (net target, weight -> actual USDT notional):")
        for i, (p, w) in enumerate(self._parsed_buy_levels, 1):
            notional = self._level_notional(TradeType.BUY, w)
            lines.append(f"    L{i}: {p * 100:.3f}% | w={w:g} -> ${notional:.2f}")
        lines.append("  SELL LEVELS:")
        for i, (p, w) in enumerate(self._parsed_sell_levels, 1):
            notional = self._level_notional(TradeType.SELL, w)
            lines.append(f"    L{i}: {p * 100:.3f}% | w={w:g} -> ${notional:.2f}")

        if self._spread_ranking:
            lines.append(f"\n  TOP 15 PAIRS (of {len(self._spread_ranking)}):")
            lines.append(
                f"  {'#':<3} {'Pair':<16} {'Best%':<9} {'Buy%':<9} {'Sell%':<9} {'Status':<10}"
            )
            lines.append(
                f"  {'-' * 3:<3} {'-' * 16:<16} {'-' * 9:<9} {'-' * 9:<9} "
                f"{'-' * 9:<9} {'-' * 10:<10}"
            )
            for i, (pair, best, buy, sell) in enumerate(self._spread_ranking[:15], 1):
                min_eligible = self._min_eligible_raw_spread(pair)
                if pair in self._quarantined_pairs:
                    st = "QUARANTINE"
                elif pair in self._switching_pairs:
                    st = "SWITCH"
                elif pair in self._active_pairs:
                    st = "ACTIVE"
                elif best >= min_eligible:
                    st = "ELIGIBLE"
                else:
                    st = "-"
                lines.append(
                    f"  {i:<3} {pair:<16} {best * 100:>6.3f}%  "
                    f"{buy * 100:>6.3f}%  {sell * 100:>6.3f}%  {st:<10}"
                )

        all_execs = self.get_all_executors()
        active = [e for e in all_execs if not e.is_done]
        done = [e for e in all_execs if e.is_done and self._executor_has_filled(e)]

        if active:
            lines.append(f"\n  ACTIVE EXECUTORS ({len(active)}):")
            lines.append(
                f"  {'ID':<10} {'Pair':<16} {'Side':<5} {'Target%':<9} {'Age':<8} {'Status':<14}"
            )
            for e in active[:20]:
                pair = e.config.buying_market.trading_pair
                side = "BUY" if e.config.maker_side == TradeType.BUY else "SELL"
                target = f"{e.config.target_profitability * 100:.3f}%"
                age = f"{e.age:.0f}s" if getattr(e, "age", None) else "N/A"
                status = getattr(e, "status", None)
                status_name = status.name if status else "-"
                marker = "!HEDGE" if e.id in self._hanging_hedge_executor_ids else ""
                lines.append(
                    f"  {e.id[:8]:<10} {pair:<16} {side:<5} {target:<9} {age:<8} "
                    f"{status_name:<14} {marker}"
                )

        if done:
            total_pnl = sum(
                getattr(e, "net_pnl_quote", Decimal("0")) or Decimal("0") for e in done
            )
            lines.append(
                f"\n  COMPLETED ({len(done)}): Total Net PnL = {total_pnl:+.4f} USDT"
            )
            recent = sorted(
                done, key=lambda e: getattr(e, "close_timestamp", 0) or 0, reverse=True
            )[:5]
            for e in recent:
                pnl = getattr(e, "net_pnl_quote", Decimal("0")) or Decimal("0")
                lines.append(
                    f"    {e.config.buying_market.trading_pair}: {pnl:+.4f} USDT"
                )

        lines.append(f"{'=' * 80}\n")
        return original + "\n".join(lines)
