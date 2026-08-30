"""
XEMM Inventory Scanner – v3.1

Changelog vs v3.0 (review fixes):
  [CRIT-1]  Spread formula corrected:
              buy_spread  = (taker_bid  - maker_ask) / maker_ask
              sell_spread = (maker_bid  - taker_ask) / taker_ask
  [CRIT-2]  Partial-fill recovery in _place_inventory_buy: if taker order
              fails after maker already sent, maker order is cancelled and
              state stays IDLE.  Same pattern for _place_inventory_sell.
  [CRIT-3]  _inventory_buy_complete validates actual balance against
              _FILL_THRESHOLD instead of only checking in-flight status.
  [CRIT-4]  _imbalance counts ALL executors (active + done), not only done.
  [CRIT-5]  Inventory orders use OrderType.LIMIT with aggressive price
              instead of OrderType.MARKET (avoids connector ValueError and
              gives real slippage protection).
  [CRIT-6]  Decimal vs float: target_profitability cast to Decimal in level
              lookups to prevent duplicate executors on same level.
  [CRIT-7]  maker_connector != taker_connector validated at config level.
  [HIGH-1]  _place_inventory_sell result checked in _step_xemm_running.
  [HIGH-2]  _place_inventory_sell returns False when price unavailable.
  [HIGH-3]  _step_idle only sets _current_pair after successful buy.
  [HIGH-4]  min_entry_spread clamped >= _min_eligible_spread at startup.
  [HIGH-5]  time.time() replaced with self.current_timestamp throughout.
  [MED-1]   on_stop() overridden for graceful shutdown.
  [MED-2]   Magic numbers extracted to named constants.
  [MED-3]   Balance checked per-exchange before placing inventory orders.
  [MED-4]   Mutable Pydantic defaults use Field(default_factory=...).
  [MED-5]   _spread_ranking used in _step_idle (no double calc).
  [MINOR]   getattr calls log one-time warning on missing executor attribute.
"""

import os
import re
from decimal import Decimal
from enum import Enum
from typing import Dict, List, Optional, Set, Tuple

from pydantic import Field, field_validator, model_validator

from hummingbot.client.config.config_data_types import ClientFieldData
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import OrderType, PriceType, TradeType
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase
from hummingbot.strategy_v2.executors.data_types import ConnectorPair
from hummingbot.strategy_v2.executors.xemm_executor.data_types import XEMMExecutorConfig
from hummingbot.strategy_v2.models.executor_actions import (
    CreateExecutorAction,
    ExecutorAction,
    StopExecutorAction,
)


# ─────────────────────────────── module constants ────────────────────────────

DEFAULT_SCAN_POOL = (
    "SOL-USDT,ADA-USDT,XRP-USDT,DOGE-USDT,TRX-USDT,LINK-USDT,DOT-USDT,"
    "AVAX-USDT,POL-USDT,LTC-USDT,ATOM-USDT,NEAR-USDT,APT-USDT,ARB-USDT,"
    "OP-USDT,SUI-USDT,FIL-USDT,SAND-USDT,AAVE-USDT,UNI-USDT"
)

# Pair name validation (relaxed length cap to 20 chars per token)
_PAIR_RE = re.compile(r"^[A-Z0-9]{2,20}-[A-Z0-9]{2,20}$")

# [MED-2] Named constants (no magic numbers in code)
_ORDER_FILL_TIMEOUT    = Decimal("30")    # seconds to wait for inventory order fill
_FILL_THRESHOLD        = Decimal("0.80")  # min fill ratio to consider inventory ready
_MIN_ORDER_USDT        = Decimal("5")     # minimum USDT order value to bother placing
_AGGRESSION            = Decimal("5")     # slippage_buffer * AGGRESSION = price offset
_EXTRA_FEE_HEADROOM    = Decimal("0.002") # extra headroom on top of taker_fee in budget
_MIN_PROFIT_DELTA      = Decimal("0.001") # executor min_profit = target - delta
_MAX_PROFIT_DELTA      = Decimal("0.003") # executor max_profit = target + delta
_SPREAD_COLLAPSE_RATIO = Decimal("0.5")   # exit when best_spread < min_eligible * ratio


# ─────────────────────────────── lifecycle enum ──────────────────────────────

class PairLifecycle(str, Enum):
    """
    FSM states:
      IDLE          - scanning for spread opportunity
      BUYING_BASE   - aggressive-limit buy orders placed on both exchanges
      XEMM_RUNNING  - XEMM executors running; monitoring for exit signal
      SELLING_BASE  - draining executors; selling inventory on both exchanges
    """
    IDLE         = "IDLE"
    BUYING_BASE  = "BUYING_BASE"
    XEMM_RUNNING = "XEMM_RUNNING"
    SELLING_BASE = "SELLING_BASE"


# ─────────────────────────────── config ──────────────────────────────────────

class XEMMInventoryScannerConfig(StrategyV2ConfigBase):
    # [MED-4] use default_factory for mutable defaults
    script_file_name: str = Field(default_factory=lambda: os.path.basename(__file__))
    candles_config: List[CandlesConfig] = Field(default_factory=list)
    controllers_config: List[str] = Field(default_factory=list)
    markets: Dict[str, Set[str]] = Field(default_factory=dict)

    maker_connector: str = Field(
        default="mexc_paper_trade",
        client_data=ClientFieldData(
            prompt=lambda e: "Maker connector (limit orders): ",
            prompt_on_new=True,
        ))
    taker_connector: str = Field(
        default="binance_paper_trade",
        client_data=ClientFieldData(
            prompt=lambda e: "Taker connector (hedge/market): ",
            prompt_on_new=True,
        ))
    scan_pairs: str = Field(
        default=DEFAULT_SCAN_POOL,
        client_data=ClientFieldData(
            prompt=lambda e: "Comma-separated pairs to scan: ",
            prompt_on_new=True,
        ))
    excluded_pairs: str = Field(
        default="",
        client_data=ClientFieldData(
            prompt=lambda e: "Pairs to exclude (comma-separated, or leave empty): ",
            prompt_on_new=True,
        ))
    buy_levels_targets_amount: str = Field(
        default="0.003,30-0.005,70",
        client_data=ClientFieldData(
            prompt=lambda e: "Buy levels net_profit,amount_usdt joined by '-' (e.g. 0.003,30-0.005,70): ",
            prompt_on_new=True,
        ))
    sell_levels_targets_amount: str = Field(
        default="0.003,30-0.005,70",
        client_data=ClientFieldData(
            prompt=lambda e: "Sell levels net_profit,amount_usdt joined by '-': ",
            prompt_on_new=True,
        ))
    maker_fee_pct: Decimal = Field(
        default=Decimal("0.001"),
        client_data=ClientFieldData(
            prompt=lambda e: "Maker fee pct (0.001 = 0.1%): ",
            prompt_on_new=True,
        ))
    taker_fee_pct: Decimal = Field(
        default=Decimal("0.001"),
        client_data=ClientFieldData(
            prompt=lambda e: "Taker fee pct (0.001 = 0.1%): ",
            prompt_on_new=True,
        ))
    slippage_buffer_pct: Decimal = Field(
        default=Decimal("0.0005"),
        client_data=ClientFieldData(
            prompt=lambda e: "Slippage buffer pct (0.0005 = 0.05%): ",
            prompt_on_new=True,
        ))
    budget_pct: Decimal = Field(
        default=Decimal("0.5"),
        client_data=ClientFieldData(
            prompt=lambda e: "Fraction of total USDT per pair (0.5 = 50%): ",
            prompt_on_new=True,
        ))
    min_entry_spread: Decimal = Field(
        default=Decimal("0.005"),
        client_data=ClientFieldData(
            prompt=lambda e: "Min raw spread to buy base and start XEMM (0.005 = 0.5%): ",
            prompt_on_new=True,
        ))
    min_xemm_runtime: int = Field(
        default=300,
        client_data=ClientFieldData(
            prompt=lambda e: "Min XEMM runtime in seconds before switch allowed (default 300): ",
            prompt_on_new=True,
        ))
    min_spread_to_switch: Decimal = Field(
        default=Decimal("0.002"),
        client_data=ClientFieldData(
            prompt=lambda e: "Min spread advantage to trigger pair switch (0.002 = 0.2%): ",
            prompt_on_new=True,
        ))
    scan_interval: int = Field(
        default=10,
        client_data=ClientFieldData(
            prompt=lambda e: "Spread scan interval in seconds: ",
            prompt_on_new=True,
        ))
    max_executors_imbalance: int = Field(
        default=3,
        client_data=ClientFieldData(
            prompt=lambda e: "Max net buy/sell executor imbalance per pair: ",
            prompt_on_new=True,
        ))
    min_order_lifetime: int = Field(
        default=90,
        client_data=ClientFieldData(
            prompt=lambda e: "Cancel unfilled maker executor after N seconds (0 = never): ",
            prompt_on_new=True,
        ))

    @field_validator("buy_levels_targets_amount", "sell_levels_targets_amount", mode="before")
    @classmethod
    def validate_levels(cls, v):
        if isinstance(v, str):
            if not v.strip():
                raise ValueError("Level string must not be empty")
            for part in v.split("-"):
                vals = [x.strip() for x in part.split(",")]
                if len(vals) != 2:
                    raise ValueError(
                        f"Invalid level format: {part!r}. Expected 'net_profit,amount'"
                    )
                if Decimal(vals[0]) <= 0 or Decimal(vals[1]) <= 0:
                    raise ValueError(f"Level values must be positive: {part!r}")
        return v

    # [CRIT-7] maker and taker must differ
    @model_validator(mode="after")
    def check_connectors_differ(self):
        if self.maker_connector.strip() == self.taker_connector.strip():
            raise ValueError(
                "maker_connector and taker_connector must be different exchanges"
            )
        return self

    def parse_levels(self) -> Tuple[List[Tuple[Decimal, Decimal]], List[Tuple[Decimal, Decimal]]]:
        return (
            _parse_level_string(self.buy_levels_targets_amount),
            _parse_level_string(self.sell_levels_targets_amount),
        )

    def parse_scan_pairs(self) -> List[str]:
        raw = [p.strip().upper() for p in self.scan_pairs.split(",") if p.strip()]
        excluded = {p.strip().upper() for p in self.excluded_pairs.split(",") if p.strip()}
        valid: List[str] = []
        invalid: List[str] = []
        seen: Set[str] = set()
        for p in raw:
            if p in excluded or p in seen:
                continue
            if not _PAIR_RE.match(p):
                invalid.append(p)
                continue
            seen.add(p)
            valid.append(p)
        if invalid:
            raise ValueError(
                f"Invalid trading pair format(s): {invalid}. "
                "Expected BASE-QUOTE (e.g. SOL-USDT)."
            )
        return valid


def _parse_level_string(s: str) -> List[Tuple[Decimal, Decimal]]:
    levels: List[Tuple[Decimal, Decimal]] = []
    for part in s.split("-"):
        profit_str, amount_str = [x.strip() for x in part.split(",")]
        levels.append((Decimal(profit_str), Decimal(amount_str)))
    return sorted(levels, key=lambda x: x[0])


# ─────────────────────────────── strategy ────────────────────────────────────

class XEMMInventoryScanner(StrategyV2Base):
    """
    XEMM Inventory Scanner  v3.1

    FSM life-cycle:
        IDLE -> BUYING_BASE -> XEMM_RUNNING -> SELLING_BASE -> IDLE
                                     |                           ^
                                     +-- (next pair queued) -----+

    Cost economics:
        Inventory round-trip = 2x taker_fee (buy) + 2x taker_fee (sell) ~= 0.4%
        XEMM per-trade cost  = maker_fee + taker_fee + slippage ~= 0.25%
        min_entry_spread is auto-clamped >= min_xemm_eligible_spread so that
        XEMM executors can always open after inventory is purchased.
    """

    @classmethod
    def init_markets(cls, config: XEMMInventoryScannerConfig):
        pairs = set(config.parse_scan_pairs())
        if not pairs:
            raise ValueError("scan_pairs is empty")
        cls.markets = {
            config.maker_connector: pairs,
            config.taker_connector: pairs,
        }

    def __init__(self, connectors: Dict[str, ConnectorBase], config: XEMMInventoryScannerConfig):
        super().__init__(connectors, config)
        self.config: XEMMInventoryScannerConfig = config

        buy_levels, sell_levels = config.parse_levels()
        self._parsed_buy_levels: List[Tuple[Decimal, Decimal]] = buy_levels
        self._parsed_sell_levels: List[Tuple[Decimal, Decimal]] = sell_levels

        self._scan_universe: List[str] = config.parse_scan_pairs()
        self._spread_ranking: List[Tuple[str, Decimal, Decimal, Decimal]] = []
        self._last_scan_ts: Decimal = Decimal("0")

        # [HIGH-4] effective entry threshold: >= min XEMM eligible spread
        self._effective_entry_spread: Decimal = max(
            config.min_entry_spread,
            self._calc_min_eligible(buy_levels, sell_levels, config),
        )

        # FSM
        self._lifecycle: PairLifecycle = PairLifecycle.IDLE
        self._current_pair: Optional[str] = None
        self._next_pair: Optional[str] = None

        # [HIGH-5] Timestamps as Decimal using self.current_timestamp
        self._xemm_start_ts: Decimal = Decimal("0")
        self._buy_placed_ts: Decimal = Decimal("0")
        self._sell_placed_ts: Decimal = Decimal("0")

        # Inventory tracking
        self._target_base_per_exchange: Decimal = Decimal("0")
        self._entry_order_ids: Dict[str, str] = {}
        self._exit_order_ids: Dict[str, str] = {}

        # XEMM exit flags
        self._exit_triggered: bool = False
        self._stop_sent: bool = False

        # One-time attribute warning log
        self._warned_attrs: Set[str] = set()

    # ─────────────────────────── static helper ───────────────────────────────

    @staticmethod
    def _calc_min_eligible(
        buy_levels: List[Tuple[Decimal, Decimal]],
        sell_levels: List[Tuple[Decimal, Decimal]],
        config: XEMMInventoryScannerConfig,
    ) -> Decimal:
        min_target = min(
            min(t for t, _ in buy_levels),
            min(t for t, _ in sell_levels),
        )
        return min_target + config.maker_fee_pct + config.taker_fee_pct + config.slippage_buffer_pct

    # ─────────────────────────── instance helpers ────────────────────────────

    def _now(self) -> Decimal:
        """Backtesting-safe current timestamp as Decimal."""
        return Decimal(str(self.current_timestamp))

    def _available(self, connector: str, asset: str) -> Decimal:
        try:
            return Decimal(str(self.connectors[connector].get_available_balance(asset)))
        except Exception:
            return Decimal("0")

    def _total_usdt(self) -> Decimal:
        return (
            self._available(self.config.maker_connector, "USDT")
            + self._available(self.config.taker_connector, "USDT")
        )

    @staticmethod
    def _base_of(pair: str) -> str:
        return pair.split("-")[0]

    def _mid_price(self, pair: str) -> Optional[Decimal]:
        try:
            p = self.market_data_provider.get_price_by_type(
                self.config.maker_connector, pair, PriceType.MidPrice
            )
            return Decimal(str(p)) if p and p > 0 else None
        except Exception:
            return None

    def _order_pending(self, connector: str, order_id: str) -> bool:
        if not order_id:
            return False
        try:
            return order_id in self.connectors[connector].in_flight_orders
        except Exception:
            return False

    def _exec_attr(self, e, attr: str, default):
        """[MINOR] getattr with one-time warning on missing attribute."""
        val = getattr(e, attr, None)
        if val is None and attr not in self._warned_attrs:
            self.logger().warning(
                f"XEMMExecutor missing attribute '{attr}' – check Hummingbot version. "
                f"Using default={default!r}."
            )
            self._warned_attrs.add(attr)
        return val if val is not None else default

    # ─────────────────────────────── spread ──────────────────────────────────

    def _calculate_spread(
        self, pair: str
    ) -> Optional[Tuple[Decimal, Decimal, Decimal, Decimal]]:
        """
        Returns (best, buy_spread, sell_spread, maker_mid) or None.

        [CRIT-1] Corrected cross-exchange spread formulas:
          buy_spread  = (taker_bid - maker_ask) / maker_ask
            post limit buy at maker_ask, hedge sell at taker_bid
          sell_spread = (maker_bid - taker_ask) / taker_ask
            post limit sell at maker_bid, hedge buy at taker_ask
        """
        try:
            mdp = self.market_data_provider
            mc, tc = self.config.maker_connector, self.config.taker_connector

            maker_mid = mdp.get_price_by_type(mc, pair, PriceType.MidPrice)
            taker_mid = mdp.get_price_by_type(tc, pair, PriceType.MidPrice)
            if not maker_mid or not taker_mid or maker_mid <= 0 or taker_mid <= 0:
                return None

            maker_ask = mdp.get_price_by_type(mc, pair, PriceType.BestAsk)
            maker_bid = mdp.get_price_by_type(mc, pair, PriceType.BestBid)
            taker_ask = mdp.get_price_by_type(tc, pair, PriceType.BestAsk)
            taker_bid = mdp.get_price_by_type(tc, pair, PriceType.BestBid)
            if any(p is None or p <= 0 for p in (maker_ask, maker_bid, taker_ask, taker_bid)):
                return None

            # [CRIT-1] corrected formulas
            d_maker_ask = Decimal(str(maker_ask))
            d_maker_bid = Decimal(str(maker_bid))
            d_taker_ask = Decimal(str(taker_ask))
            d_taker_bid = Decimal(str(taker_bid))

            buy_spread  = (d_taker_bid - d_maker_ask) / d_maker_ask
            sell_spread = (d_maker_bid - d_taker_ask) / d_taker_ask
            best = max(buy_spread, sell_spread)
            return best, buy_spread, sell_spread, Decimal(str(maker_mid))
        except Exception as e:
            self.logger().debug(f"Spread calc error for {pair}: {e}")
            return None

    def _scan_and_rank(self) -> None:
        results: List[Tuple[str, Decimal, Decimal, Decimal]] = []
        for pair in self._scan_universe:
            data = self._calculate_spread(pair)
            if data is None:
                continue
            best, buy, sell, _ = data
            results.append((pair, best, buy, sell))
        results.sort(key=lambda x: x[1], reverse=True)
        self._spread_ranking = results

    def _cost_pct(self) -> Decimal:
        """Per-executor XEMM cost: one maker + one taker + slippage buffer."""
        return (
            self.config.maker_fee_pct
            + self.config.taker_fee_pct
            + self.config.slippage_buffer_pct
        )

    def _min_eligible_spread(self) -> Decimal:
        return self._calc_min_eligible(
            self._parsed_buy_levels, self._parsed_sell_levels, self.config
        )

    def _best_eligible_pair(
        self, exclude: Optional[str] = None
    ) -> Optional[Tuple[str, Decimal]]:
        """[MED-5] Use cached _spread_ranking, no extra _calculate_spread call."""
        for pair, best, _, _ in self._spread_ranking:
            if pair == exclude:
                continue
            if best >= self._effective_entry_spread:
                return pair, best
        return None

    # ─────────────────────────── inventory orders ────────────────────────────

    def _place_inventory_buy(self, pair: str) -> bool:
        """
        [CRIT-2] Atomic placement: cancel maker order if taker placement fails.
        [CRIT-5] Uses OrderType.LIMIT with aggressive price.
        [MED-3]  Per-exchange budget capped by actual available balance.
        """
        price = self._mid_price(pair)
        if price is None:
            self.logger().warning(f"[INV BUY] No price for {pair}")
            return False

        maker_usdt = self._available(self.config.maker_connector, "USDT")
        taker_usdt = self._available(self.config.taker_connector, "USDT")

        # [MED-3] do not exceed available balance on either exchange
        fee_headroom = Decimal("1") + self.config.taker_fee_pct + _EXTRA_FEE_HEADROOM
        desired = self._total_usdt() * self.config.budget_pct / Decimal("2")
        per_exchange_usdt = min(
            desired,
            maker_usdt / fee_headroom,
            taker_usdt / fee_headroom,
        )

        if per_exchange_usdt < _MIN_ORDER_USDT:
            self.logger().warning(
                f"[INV BUY] Per-exchange budget ${per_exchange_usdt:.2f} too small "
                f"(maker={maker_usdt:.2f}, taker={taker_usdt:.2f} USDT)"
            )
            return False

        base_amount = per_exchange_usdt / price
        self._target_base_per_exchange = base_amount

        buy_price = price * (Decimal("1") + self.config.slippage_buffer_pct * _AGGRESSION)

        # [CRIT-2] sequential placement with rollback
        maker_oid = ""
        try:
            maker_oid = self.buy(
                self.config.maker_connector, pair,
                base_amount, OrderType.LIMIT, buy_price,
            )
        except Exception as e:
            self.logger().error(f"[INV BUY] Maker buy failed for {pair}: {e}")
            return False

        try:
            taker_oid = self.buy(
                self.config.taker_connector, pair,
                base_amount, OrderType.LIMIT, buy_price,
            )
        except Exception as e:
            self.logger().error(
                f"[INV BUY] Taker buy failed for {pair}: {e}. "
                f"Cancelling maker order {maker_oid}."
            )
            try:
                self.cancel(self.config.maker_connector, pair, maker_oid)
            except Exception as ce:
                self.logger().error(f"[INV BUY] Cancel maker failed {maker_oid}: {ce}")
            return False

        self._entry_order_ids = {"maker": maker_oid, "taker": taker_oid}
        self._buy_placed_ts = self._now()
        self.logger().info(
            f"[INV BUY] {pair}: {base_amount:.4f} {self._base_of(pair)} "
            f"(${per_exchange_usdt:.2f} USDT each) @ limit {buy_price:.6f}"
        )
        return True

    def _inventory_buy_complete(self, pair: str) -> bool:
        """
        [CRIT-3] True when orders off in-flight AND balance >= FILL_THRESHOLD,
        OR hard timeout reached.
        """
        maker_pending = self._order_pending(
            self.config.maker_connector, self._entry_order_ids.get("maker", "")
        )
        taker_pending = self._order_pending(
            self.config.taker_connector, self._entry_order_ids.get("taker", "")
        )

        timed_out = (self._now() - self._buy_placed_ts) > _ORDER_FILL_TIMEOUT

        if not maker_pending and not taker_pending:
            base = self._base_of(pair)
            mb = self._available(self.config.maker_connector, base)
            tb = self._available(self.config.taker_connector, base)

            # [CRIT-3] verify fill by actual balance
            if self._target_base_per_exchange > 0:
                fill_ratio = (mb + tb) / (self._target_base_per_exchange * Decimal("2"))
                if fill_ratio < _FILL_THRESHOLD and not timed_out:
                    self.logger().debug(
                        f"[INV BUY] {pair}: orders cleared but fill ratio "
                        f"{fill_ratio * 100:.1f}% < {_FILL_THRESHOLD * 100:.0f}%. Waiting..."
                    )
                    return False
                if fill_ratio < _FILL_THRESHOLD:
                    self.logger().warning(
                        f"[INV BUY] {pair}: low fill ratio {fill_ratio * 100:.1f}% after timeout. "
                        f"Proceeding (check inventory)."
                    )
            self.logger().info(
                f"[INV BUY] {pair} confirmed – maker={mb:.4f}, taker={tb:.4f} {self._base_of(pair)}"
            )
            return True

        if timed_out:
            base = self._base_of(pair)
            mb = self._available(self.config.maker_connector, base)
            tb = self._available(self.config.taker_connector, base)
            self.logger().warning(
                f"[INV BUY] {pair}: hard timeout {_ORDER_FILL_TIMEOUT}s. "
                f"Proceeding with maker={mb:.4f}, taker={tb:.4f} {base}"
            )
            return True

        return False

    def _place_inventory_sell(self, pair: str) -> bool:
        """
        [HIGH-2] Returns False when price unavailable (stays in SELLING_BASE).
        [CRIT-2] Cancel maker if taker sell fails.
        [CRIT-5] Uses OrderType.LIMIT.
        """
        price = self._mid_price(pair)
        if price is None:
            self.logger().warning(f"[INV SELL] No price for {pair} – retrying next tick")
            return False  # [HIGH-2] do NOT advance to IDLE

        base = self._base_of(pair)
        maker_base = self._available(self.config.maker_connector, base)
        taker_base = self._available(self.config.taker_connector, base)
        sell_price = price * (Decimal("1") - self.config.slippage_buffer_pct * _AGGRESSION)

        maker_oid = ""
        if maker_base * price >= _MIN_ORDER_USDT:
            try:
                maker_oid = self.sell(
                    self.config.maker_connector, pair,
                    maker_base, OrderType.LIMIT, sell_price,
                )
                self.logger().info(
                    f"[INV SELL] {pair}: {maker_base:.4f} {base} on maker"
                )
            except Exception as e:
                self.logger().error(f"[INV SELL] Maker sell failed for {pair}: {e}")
                return False

        if taker_base * price >= _MIN_ORDER_USDT:
            try:
                taker_oid = self.sell(
                    self.config.taker_connector, pair,
                    taker_base, OrderType.LIMIT, sell_price,
                )
                self.logger().info(
                    f"[INV SELL] {pair}: {taker_base:.4f} {base} on taker"
                )
            except Exception as e:
                self.logger().error(
                    f"[INV SELL] Taker sell failed for {pair}: {e}. "
                    f"Cancelling maker {maker_oid}."
                )
                if maker_oid:
                    try:
                        self.cancel(self.config.maker_connector, pair, maker_oid)
                    except Exception as ce:
                        self.logger().error(f"[INV SELL] Cancel maker failed {maker_oid}: {ce}")
                return False
        else:
            taker_oid = ""

        self._exit_order_ids = {"maker": maker_oid, "taker": taker_oid}
        self._sell_placed_ts = self._now()
        return True

    def _inventory_sell_complete(self, pair: str) -> bool:
        maker_pending = self._order_pending(
            self.config.maker_connector, self._exit_order_ids.get("maker", "")
        )
        taker_pending = self._order_pending(
            self.config.taker_connector, self._exit_order_ids.get("taker", "")
        )
        if not maker_pending and not taker_pending:
            return True
        if (self._now() - self._sell_placed_ts) > _ORDER_FILL_TIMEOUT:
            self.logger().warning(
                f"[INV SELL] {pair}: timeout {_ORDER_FILL_TIMEOUT}s – proceeding"
            )
            return True
        return False

    # ─────────────────────────── XEMM executor helpers ───────────────────────

    def _executors_for(self, pair: str) -> list:
        return self.filter_executors(
            executors=self.get_all_executors(),
            filter_func=lambda e: (
                e.config.buying_market.trading_pair == pair
                or e.config.selling_market.trading_pair == pair
            ),
        )

    def _active_executors_for(self, pair: str) -> list:
        return [e for e in self._executors_for(pair) if not e.is_done]

    def _has_fill(self, e) -> bool:
        val = self._exec_attr(e, "filled_amount_quote", Decimal("0"))
        try:
            return Decimal(str(val)) > Decimal("0")
        except Exception:
            return False

    def _age(self, e) -> Decimal:
        ts = self._exec_attr(e, "timestamp", None)
        if ts is None or float(ts) <= 0:
            return Decimal("0")
        return max(Decimal("0"), self._now() - Decimal(str(ts)))

    def _stop_idle(self, pair: str) -> List[StopExecutorAction]:
        return [
            StopExecutorAction(executor_id=e.id)
            for e in self._active_executors_for(pair)
            if not self._has_fill(e)
        ]

    def _cancel_stale(self, pair: str) -> List[StopExecutorAction]:
        if self.config.min_order_lifetime <= 0:
            return []
        actions = []
        for e in self._active_executors_for(pair):
            age = self._age(e)
            if age >= self.config.min_order_lifetime and not self._has_fill(e):
                self.logger().info(
                    f"[STALE] {str(e.id)[:8]} {pair} age={float(age):.0f}s"
                )
                actions.append(StopExecutorAction(executor_id=e.id))
        return actions

    def _imbalance(self, pair: str) -> int:
        """
        [CRIT-4] Count ALL executors (active + done) with fills, not only done.
        Prevents accumulation beyond max_executors_imbalance while orders are open.
        """
        execs = self._executors_for(pair)
        net_buy = sum(
            1 for e in execs
            if e.config.maker_side == TradeType.BUY and self._has_fill(e)
        )
        net_sell = sum(
            1 for e in execs
            if e.config.maker_side == TradeType.SELL and self._has_fill(e)
        )
        return net_buy - net_sell

    def _active_buy_levels(self, pair: str) -> Dict[Decimal, list]:
        """[CRIT-6] Cast target_profitability to Decimal to prevent float mismatch."""
        actives = [
            e for e in self._active_executors_for(pair)
            if e.config.maker_side == TradeType.BUY
        ]
        return {
            t: [
                e for e in actives
                if Decimal(str(e.config.target_profitability)) == t
            ]
            for t, _ in self._parsed_buy_levels
        }

    def _active_sell_levels(self, pair: str) -> Dict[Decimal, list]:
        actives = [
            e for e in self._active_executors_for(pair)
            if e.config.maker_side == TradeType.SELL
        ]
        return {
            t: [
                e for e in actives
                if Decimal(str(e.config.target_profitability)) == t
            ]
            for t, _ in self._parsed_sell_levels
        }

    def _build_executor(
        self,
        pair: str,
        mid_price: Decimal,
        maker_side: TradeType,
        target_profit: Decimal,
        amount_quote: Decimal,
    ) -> CreateExecutorAction:
        min_profit = max(target_profit - _MIN_PROFIT_DELTA, Decimal("0"))
        max_profit = target_profit + _MAX_PROFIT_DELTA
        amount_base = amount_quote / mid_price

        if maker_side == TradeType.BUY:
            buying  = ConnectorPair(connector_name=self.config.maker_connector, trading_pair=pair)
            selling = ConnectorPair(connector_name=self.config.taker_connector, trading_pair=pair)
        else:
            buying  = ConnectorPair(connector_name=self.config.taker_connector, trading_pair=pair)
            selling = ConnectorPair(connector_name=self.config.maker_connector, trading_pair=pair)

        return CreateExecutorAction(
            executor_config=XEMMExecutorConfig(
                timestamp=self.current_timestamp,
                buying_market=buying,
                selling_market=selling,
                maker_side=maker_side,
                order_amount=amount_base,
                min_profitability=min_profit,
                target_profitability=target_profit,
                max_profitability=max_profit,
            )
        )

    # ─────────────────────────────── main tick ───────────────────────────────

    def on_tick(self):
        if self._is_stop_triggered:
            return
        if not self.market_data_provider.ready:
            return
        self.update_executors_info()

        now = self._now()
        if now - self._last_scan_ts >= self.config.scan_interval:
            self._scan_and_rank()
            self._last_scan_ts = now

        actions: List[ExecutorAction] = []

        if self._lifecycle == PairLifecycle.IDLE:
            self._step_idle()
        elif self._lifecycle == PairLifecycle.BUYING_BASE:
            self._step_buying_base()
        elif self._lifecycle == PairLifecycle.XEMM_RUNNING:
            actions = self._step_xemm_running()
        elif self._lifecycle == PairLifecycle.SELLING_BASE:
            self._step_selling_base()

        for action in actions:
            self.executor_orchestrator.execute_action(action)

    def on_stop(self):
        """
        [MED-1] Graceful shutdown: cancel all idle XEMM executors.
        Filled executors are left to complete their taker hedge.
        NOTE: Inventory is NOT auto-sold – check and liquidate manually if needed.
        """
        self.logger().info("[STOP] Cancelling idle executors...")
        for pair in self._scan_universe:
            for e in self._active_executors_for(pair):
                if not self._has_fill(e):
                    try:
                        self.executor_orchestrator.execute_action(
                            StopExecutorAction(executor_id=e.id)
                        )
                    except Exception as ex:
                        self.logger().warning(
                            f"[STOP] Could not stop executor {str(e.id)[:8]}: {ex}"
                        )
        if self._current_pair:
            base = self._base_of(self._current_pair)
            mb = self._available(self.config.maker_connector, base)
            tb = self._available(self.config.taker_connector, base)
            self.logger().warning(
                f"[STOP] Inventory remaining for {self._current_pair}: "
                f"maker={mb:.4f}, taker={tb:.4f} {base}. Liquidate manually."
            )

    # ─────────────────────────────── FSM steps ───────────────────────────────

    def _step_idle(self) -> None:
        result = self._best_eligible_pair()  # [MED-5] uses cached ranking
        if result is None:
            return
        best_pair, best_spread = result

        self.logger().info(
            f"[IDLE -> BUYING_BASE] {best_pair}  "
            f"spread={float(best_spread) * 100:.3f}%  "
            f"threshold={float(self._effective_entry_spread) * 100:.2f}%"
        )

        self._next_pair = None
        self._exit_triggered = False
        self._stop_sent = False

        # [HIGH-3] set _current_pair ONLY after successful order placement
        if self._place_inventory_buy(best_pair):
            self._current_pair = best_pair
            self._lifecycle = PairLifecycle.BUYING_BASE

    def _step_buying_base(self) -> None:
        if self._current_pair is None:
            self._lifecycle = PairLifecycle.IDLE
            return
        if self._inventory_buy_complete(self._current_pair):
            self.logger().info(
                f"[BUYING_BASE -> XEMM_RUNNING] {self._current_pair}: inventory confirmed"
            )
            self._lifecycle = PairLifecycle.XEMM_RUNNING
            self._xemm_start_ts = self._now()
            self._exit_triggered = False
            self._stop_sent = False

    def _step_xemm_running(self) -> List[ExecutorAction]:
        actions: List[ExecutorAction] = []
        pair = self._current_pair

        if pair is None:
            self._lifecycle = PairLifecycle.IDLE
            return []

        if not self._exit_triggered:
            self._exit_triggered = self._should_exit(pair)

        if self._exit_triggered:
            if not self._stop_sent:
                stop_acts = self._stop_idle(pair)
                if stop_acts:
                    self.logger().info(
                        f"[XEMM_RUNNING] {pair}: stopping {len(stop_acts)} idle executor(s)"
                    )
                    actions.extend(stop_acts)
                self._stop_sent = True

            if not self._active_executors_for(pair):
                self.logger().info(
                    f"[XEMM_RUNNING -> SELLING_BASE] {pair}: all executors drained"
                )
                # [HIGH-1] check return value; retry next tick if placement fails
                if self._place_inventory_sell(pair):
                    self._lifecycle = PairLifecycle.SELLING_BASE
                else:
                    self.logger().warning(
                        f"[XEMM_RUNNING] Sell placement failed for {pair} – retrying"
                    )
            return actions

        # Normal XEMM operation
        spread_data = self._calculate_spread(pair)
        if spread_data is None:
            return []
        _, buy_spread, sell_spread, mid_price = spread_data

        actions.extend(self._cancel_stale(pair))

        imbalance  = self._imbalance(pair)
        active_buy  = self._active_buy_levels(pair)
        active_sell = self._active_sell_levels(pair)
        cost = self._cost_pct()

        for target, amount_quote in self._parsed_buy_levels:
            if active_buy.get(target):
                continue
            if imbalance >= self.config.max_executors_imbalance:
                break
            if buy_spread < target + cost:
                continue
            actions.append(
                self._build_executor(pair, mid_price, TradeType.BUY, target, amount_quote)
            )

        for target, amount_quote in self._parsed_sell_levels:
            if active_sell.get(target):
                continue
            if imbalance <= -self.config.max_executors_imbalance:
                break
            if sell_spread < target + cost:
                continue
            actions.append(
                self._build_executor(pair, mid_price, TradeType.SELL, target, amount_quote)
            )

        return actions

    def _should_exit(self, pair: str) -> bool:
        """
        Trigger A: spread collapsed below SPREAD_COLLAPSE_RATIO × min_eligible.
        Trigger B: after min_xemm_runtime, a better pair has sufficient advantage.
        """
        spread_data = self._calculate_spread(pair)
        if spread_data is None:
            return False
        best_spread = spread_data[0]
        collapse_thresh = self._min_eligible_spread() * _SPREAD_COLLAPSE_RATIO

        if best_spread < collapse_thresh:
            self.logger().info(
                f"[EXIT-A] {pair}: spread {float(best_spread) * 100:.3f}% "
                f"< collapse threshold {float(collapse_thresh) * 100:.3f}%"
            )
            self._next_pair = None
            return True

        runtime = self._now() - self._xemm_start_ts
        if runtime < self.config.min_xemm_runtime:
            return False

        result = self._best_eligible_pair(exclude=pair)
        if result is None:
            return False
        best_other, other_spread = result

        if other_spread > best_spread + self.config.min_spread_to_switch:
            self.logger().info(
                f"[EXIT-B] {pair} -> {best_other}  "
                f"{float(best_spread) * 100:.3f}% -> {float(other_spread) * 100:.3f}%  "
                f"adv={float(other_spread - best_spread) * 100:.3f}%  "
                f"runtime={float(runtime):.0f}s"
            )
            self._next_pair = best_other
            return True

        return False

    def _step_selling_base(self) -> None:
        if self._current_pair is None:
            self._lifecycle = PairLifecycle.IDLE
            return

        if not self._inventory_sell_complete(self._current_pair):
            return

        base = self._base_of(self._current_pair)
        price = self._mid_price(self._current_pair) or Decimal("1")
        mb = self._available(self.config.maker_connector, base)
        tb = self._available(self.config.taker_connector, base)
        self.logger().info(
            f"[SELLING_BASE -> IDLE] {self._current_pair} sold. "
            f"Dust: maker={mb:.4f} taker={tb:.4f} {base} (~${float((mb + tb) * price):.2f})"
        )

        next_p = self._next_pair
        self._current_pair = None
        self._next_pair = None
        self._target_base_per_exchange = Decimal("0")
        self._entry_order_ids = {}
        self._exit_order_ids = {}
        self._exit_triggered = False
        self._stop_sent = False

        if next_p:
            self.logger().info(f"[SELLING_BASE -> BUYING_BASE] next: {next_p}")
            if self._place_inventory_buy(next_p):
                self._current_pair = next_p
                self._lifecycle = PairLifecycle.BUYING_BASE
            else:
                self._lifecycle = PairLifecycle.IDLE
        else:
            self._lifecycle = PairLifecycle.IDLE

    # ─────────────────────────────── status ──────────────────────────────────

    def format_status(self) -> str:
        original = super().format_status()
        lines = [f"\n{'=' * 80}", "  XEMM INVENTORY SCANNER  v3.1", f"{'=' * 80}"]

        lines.append(
            f"  Maker: {self.config.maker_connector}  |  "
            f"Taker: {self.config.taker_connector}"
        )
        lines.append(
            f"  State: [{self._lifecycle.value:^14s}]  |  "
            f"Current: {self._current_pair or '-'}  |  "
            f"Next: {self._next_pair or '-'}"
        )

        # Runtime bar (ASCII-safe)
        if self._lifecycle == PairLifecycle.XEMM_RUNNING and self._xemm_start_ts:
            runtime = float(self._now() - self._xemm_start_ts)
            can_switch = runtime >= self.config.min_xemm_runtime
            bar_len = 20
            filled = min(int(runtime / self.config.min_xemm_runtime * bar_len), bar_len)
            bar = "#" * filled + "." * (bar_len - filled)
            lines.append(
                f"  Runtime: [{bar}] {runtime:.0f}s / {self.config.min_xemm_runtime}s  "
                f"{'[CAN SWITCH]' if can_switch else '[LOCKED]'}"
            )

        # Inventory snapshot
        if self._current_pair:
            base = self._base_of(self._current_pair)
            mb = self._available(self.config.maker_connector, base)
            tb = self._available(self.config.taker_connector, base)
            price = self._mid_price(self._current_pair) or Decimal("1")
            lines.append(
                f"  Inventory: {float(mb):.4f} {base} (maker)  |  "
                f"{float(tb):.4f} {base} (taker)  |  "
                f"~${float((mb + tb) * price):.2f}  |  "
                f"${float(self._total_usdt()):.2f} USDT free"
            )

        lines.append(
            f"  Entry spread: >={float(self._effective_entry_spread) * 100:.2f}%  |  "
            f"Min XEMM spread: {float(self._min_eligible_spread()) * 100:.3f}%  |  "
            f"Switch adv: >={float(self.config.min_spread_to_switch) * 100:.2f}%  |  "
            f"Budget: {float(self.config.budget_pct) * 100:.0f}%  |  "
            f"Min runtime: {self.config.min_xemm_runtime}s"
        )

        if self._spread_ranking:
            lines.append(f"\n  TOP 15 PAIRS  (pool: {len(self._spread_ranking)}):")
            lines.append(
                f"  {'#':<3} {'Pair':<16} {'Best%':<9} {'Buy%':<9} {'Sell%':<9} {'Status':<14}"
            )
            lines.append(f"  {'-' * 65}")
            for i, (pair, best, buy, sell) in enumerate(self._spread_ranking[:15], 1):
                if pair == self._current_pair:
                    status = f"[{self._lifecycle.value}]"
                elif pair == self._next_pair:
                    status = "NEXT >"
                elif best >= self._effective_entry_spread:
                    status = "ELIGIBLE"
                else:
                    status = "-"
                lines.append(
                    f"  {i:<3} {pair:<16} {float(best) * 100:>6.3f}%  "
                    f"{float(buy) * 100:>6.3f}%  {float(sell) * 100:>6.3f}%  {status:<14}"
                )

        all_execs = self.get_all_executors()
        active = [e for e in all_execs if not e.is_done]
        done_filled = [e for e in all_execs if e.is_done and self._has_fill(e)]

        if active:
            lines.append(f"\n  ACTIVE EXECUTORS ({len(active)}):")
            lines.append(
                f"  {'ID':<10} {'Pair':<16} {'Side':<5} {'Target%':<9} {'Age':<8} {'Fill'}"
            )
            for e in active[:20]:
                side   = "BUY" if e.config.maker_side == TradeType.BUY else "SELL"
                target = f"{float(e.config.target_profitability) * 100:.3f}%"
                age    = f"{float(self._age(e)):.0f}s"
                filled = "Y" if self._has_fill(e) else "-"
                lines.append(
                    f"  {str(e.id)[:8]:<10} "
                    f"{e.config.buying_market.trading_pair:<16} "
                    f"{side:<5} {target:<9} {age:<8} {filled}"
                )

        if done_filled:
            total_pnl = sum(
                Decimal(str(self._exec_attr(e, "net_pnl_quote", Decimal("0"))))
                for e in done_filled
            )
            lines.append(
                f"\n  COMPLETED ({len(done_filled)})  |  "
                f"Total Net PnL = {float(total_pnl):+.4f} USDT"
            )
            recent = sorted(
                done_filled,
                key=lambda e: float(self._exec_attr(e, "close_timestamp", 0)),
                reverse=True,
            )[:5]
            for e in recent:
                pnl = Decimal(str(self._exec_attr(e, "net_pnl_quote", Decimal("0"))))
                lines.append(
                    f"    {e.config.buying_market.trading_pair}: {float(pnl):+.4f} USDT"
                )

        lines.append(f"{'=' * 80}\n")
        return original + "\n".join(lines)
