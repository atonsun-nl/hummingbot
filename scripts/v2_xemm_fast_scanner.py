import os
import re
import time
from decimal import Decimal
from typing import Dict, List, Optional, Set, Tuple

from pydantic import Field, field_validator

from hummingbot.client.config.config_data_types import ClientFieldData
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import PriceType, TradeType
from hummingbot.data_feed.candles_feed.data_types import CandlesConfig
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase
from hummingbot.strategy_v2.executors.data_types import ConnectorPair
from hummingbot.strategy_v2.executors.xemm_executor.data_types import XEMMExecutorConfig
from hummingbot.strategy_v2.models.executor_actions import (
    CreateExecutorAction,
    ExecutorAction,
    StopExecutorAction,
)


DEFAULT_SCAN_POOL = (
    "SOL-USDT,ADA-USDT,XRP-USDT,DOGE-USDT,TRX-USDT,LINK-USDT,DOT-USDT,"
    "AVAX-USDT,MATIC-USDT,LTC-USDT,ATOM-USDT,NEAR-USDT,APT-USDT,ARB-USDT,"
    "OP-USDT,SUI-USDT,FIL-USDT,SAND-USDT,AAVE-USDT,UNI-USDT"
)


class XEMMFastScannerConfig(StrategyV2ConfigBase):
    script_file_name: str = Field(default_factory=lambda: os.path.basename(__file__))
    candles_config: List[CandlesConfig] = []
    controllers_config: List[str] = []
    markets: Dict[str, Set[str]] = {}

    maker_connector: str = Field(
        default="kucoin",
        client_data=ClientFieldData(
            prompt=lambda e: "Maker connector (limit orders): ",
            prompt_on_new=True,
        ))
    taker_connector: str = Field(
        default="binance",
        client_data=ClientFieldData(
            prompt=lambda e: "Taker connector (hedge): ",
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
    buy_levels_targets_amount: str = Field(
        default="0.003,20-0.005,30-0.008,50",
        client_data=ClientFieldData(
            prompt=lambda e: "Buy levels NET_profit,amount_usdt joined by '-'. "
                             "Example 0.003,20-0.005,30-0.008,50: ",
            prompt_on_new=True,
        ))
    sell_levels_targets_amount: str = Field(
        default="0.003,20-0.005,30-0.008,50",
        client_data=ClientFieldData(
            prompt=lambda e: "Sell levels NET_profit,amount_usdt joined by '-': ",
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
            prompt=lambda e: "Extra slippage buffer pct for spread filtering (0.0005 = 0.05%): ",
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
    max_executors_imbalance: int = Field(
        default=3,
        client_data=ClientFieldData(
            prompt=lambda e: "Max buy/sell completed-executor count imbalance per pair: ",
            prompt_on_new=True,
        ))
    min_order_lifetime: int = Field(
        default=90,
        client_data=ClientFieldData(
            prompt=lambda e: "Cancel idle unfilled maker executor after N seconds (0 = never): ",
            prompt_on_new=True,
        ))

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
                f"Invalid trading pair format(s) in scan_pairs: {invalid}. "
                "Each entry must look like BASE-QUOTE (e.g. SOL-USDT)."
            )
        return valid


# Loose validation: BASE and QUOTE are alphanumeric (some tokens have digits).
_PAIR_RE = re.compile(r"^[A-Z0-9]{2,15}-[A-Z0-9]{2,15}$")


def _parse_level_string(s: str) -> List[Tuple[Decimal, Decimal]]:
    levels: List[Tuple[Decimal, Decimal]] = []
    for part in s.split("-"):
        profit_str, amount_str = part.split(",")
        levels.append((Decimal(profit_str), Decimal(amount_str)))
    return sorted(levels, key=lambda x: x[0])


class XEMMFastScanner(StrategyV2Base):
    """
    XEMM Fast Scanner (fixed & profitable).

    - Trades a pre-configured pool of pairs (scan_pairs) so both connectors
      track every pair's order book from startup. No async subscription gymnastics.
    - Ranks pairs by raw cross-exchange spread and selects the top N.
    - Fee- and slippage-aware filtering: only opens an executor when
      raw_spread >= target_profit + maker_fee + taker_fee + slippage_buffer.
    - Per-pair cooldown prevents flip-flop churn.
    - Force-close on switch is sent once, not every tick.
    - Never hard-stops an executor whose maker order already filled (lets the
      taker hedge complete so inventory stays neutral).
    - Multi-level buy/sell ladders per active pair with real USDT amounts.
    """

    @classmethod
    def init_markets(cls, config: XEMMFastScannerConfig):
        pairs = set(config.parse_scan_pairs())
        if not pairs:
            raise ValueError("scan_pairs is empty - provide at least one trading pair")
        cls.markets = {
            config.maker_connector: pairs,
            config.taker_connector: pairs,
        }

    def __init__(self, connectors: Dict[str, ConnectorBase], config: XEMMFastScannerConfig):
        super().__init__(connectors, config)
        self.config: XEMMFastScannerConfig = config

        buy_levels, sell_levels = config.parse_levels()
        self._parsed_buy_levels: List[Tuple[Decimal, Decimal]] = buy_levels
        self._parsed_sell_levels: List[Tuple[Decimal, Decimal]] = sell_levels

        self._scan_universe: List[str] = config.parse_scan_pairs()
        self._spread_ranking: List[Tuple[str, Decimal, Decimal, Decimal]] = []
        self._last_scan_ts: float = 0.0

        self._active_pairs: Set[str] = set()
        self._switching_pairs: Set[str] = set()
        self._pair_activated_ts: Dict[str, float] = {}
        self._pair_force_close_sent: Set[str] = set()

    # ---------------------------------------------------------------- spreads

    def _spread_floor(self) -> Decimal:
        """Minimum NET target profit across all levels."""
        min_buy = min(t[0] for t in self._parsed_buy_levels)
        min_sell = min(t[0] for t in self._parsed_sell_levels)
        return min(min_buy, min_sell)

    def _cost_pct(self) -> Decimal:
        """Expected round-trip cost (fees + slippage buffer)."""
        return (
            self.config.maker_fee_pct
            + self.config.taker_fee_pct
            + self.config.slippage_buffer_pct
        )

    def _min_eligible_raw_spread(self) -> Decimal:
        return self._spread_floor() + self._cost_pct()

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

            # maker_side == BUY: post limit buy at maker_bid, hedge by selling at
            # taker_bid. The XEMMExecutor measures profitability against the maker
            # price (see xemm_executor.py: maker_target = taker / (1 - target)),
            # so we use the same denominator here for an apples-to-apples ranking.
            buy_spread = (taker_bid - maker_bid) / maker_bid
            # maker_side == SELL: post limit sell at maker_ask, hedge by buying at
            # taker_ask.
            sell_spread = (maker_ask - taker_ask) / maker_ask
            best_spread = max(buy_spread, sell_spread)
            return best_spread, buy_spread, sell_spread, maker_mid
        except Exception as e:
            self.logger().debug(f"Could not calculate spread for {trading_pair}: {e}")
            return None

    def _scan_and_rank_pairs(self) -> None:
        results: List[Tuple[str, Decimal, Decimal, Decimal]] = []
        for pair in self._scan_universe:
            data = self._calculate_spread(pair)
            if data is None:
                continue
            best, buy, sell, _ = data
            results.append((pair, best, buy, sell))
        results.sort(key=lambda x: x[1], reverse=True)
        self._spread_ranking = results

    # --------------------------------------------------------------- routing

    def _get_top_pairs(self) -> List[str]:
        min_eligible = self._min_eligible_raw_spread()
        eligible = [(p, s) for p, s, _, _ in self._spread_ranking if s >= min_eligible]

        # Pairs currently trading and not yet flagged for rotation.
        current_active = set(self._active_pairs) - set(self._switching_pairs)
        rank_map = {p: s for p, s, _, _ in self._spread_ranking}
        now = time.time()
        to_add: List[str] = []

        for pair, spread in eligible:
            if pair in current_active or pair in to_add:
                continue
            # Effective slot count: switched-out pairs free up a slot for an
            # incoming pair, even though they remain in _active_pairs until
            # their open executors drain.
            if len(current_active) + len(to_add) >= self.config.max_active_pairs:
                if not current_active:
                    break
                switchable = [
                    (cp, rank_map.get(cp, Decimal("-1")))
                    for cp in current_active
                    if now - self._pair_activated_ts.get(cp, 0) >= self.config.min_holding_time
                ]
                if not switchable:
                    break
                worst_pair, worst_spread = min(switchable, key=lambda x: x[1])
                if spread > worst_spread + self.config.min_spread_to_switch:
                    to_add.append(pair)
                    self._switching_pairs.add(worst_pair)
                    current_active.discard(worst_pair)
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
        """True if this executor already executed a trade (maker or taker leg)."""
        val = getattr(e, "filled_amount_quote", None)
        if val is None:
            return False
        return Decimal(val) > Decimal("0")

    def _executor_age(self, e) -> float:
        """
        Seconds since the executor was created. ExecutorInfo carries a
        `timestamp` field but no `age`, so we derive it on demand.
        """
        ts = getattr(e, "timestamp", None)
        if ts is None or ts <= 0:
            return 0.0
        # current_timestamp is provided by ScriptStrategyBase; it's the clock
        # tick time in seconds, so a direct subtraction gives age in seconds.
        return max(0.0, float(self.current_timestamp) - float(ts))

    def _stop_idle_executors(self, trading_pair: str) -> List[StopExecutorAction]:
        """Stop executors that have NO fill yet (safe to cancel maker order)."""
        return [
            StopExecutorAction(executor_id=e.id)
            for e in self._get_active_executors_for_pair(trading_pair)
            if not self._executor_has_filled(e)
        ]

    def _cancel_stale_idle_executors(self, trading_pair: str) -> List[StopExecutorAction]:
        """Rotate maker orders that have been sitting unfilled too long."""
        if self.config.min_order_lifetime <= 0:
            return []
        actions: List[StopExecutorAction] = []
        for e in self._get_active_executors_for_pair(trading_pair):
            age = self._executor_age(e)
            if age < self.config.min_order_lifetime:
                continue
            if self._executor_has_filled(e):
                continue
            self.logger().info(
                f"Cancelling stale idle executor {e.id[:8]} for {trading_pair} "
                f"(age={age:.0f}s)"
            )
            actions.append(StopExecutorAction(executor_id=e.id))
        return actions

    def _imbalance(self, trading_pair: str) -> int:
        executors = self._get_executors_for_pair(trading_pair)
        done_buy = sum(
            1 for e in executors
            if e.is_done and e.config.maker_side == TradeType.BUY and self._executor_has_filled(e)
        )
        done_sell = sum(
            1 for e in executors
            if e.is_done and e.config.maker_side == TradeType.SELL and self._executor_has_filled(e)
        )
        return done_buy - done_sell

    # --------------------------------------------------------- on_tick logic

    def on_tick(self):
        # Simple-script mode: we own the tick.
        if self._is_stop_triggered:
            return
        if not self.market_data_provider.ready:
            return
        self.update_executors_info()
        actions = self.determine_executor_actions()
        for action in actions:
            self.executor_orchestrator.execute_action(action)

    def determine_executor_actions(self) -> List[ExecutorAction]:
        executor_actions: List[ExecutorAction] = []
        now = time.time()

        # -------- 1. Periodic scan + promotion/demotion of active pairs -----
        if now - self._last_scan_ts >= self.config.scan_interval:
            self._scan_and_rank_pairs()
            self._last_scan_ts = now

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

        # -------- 2. Per-active-pair decision loop --------------------------
        min_eligible = self._min_eligible_raw_spread()

        for pair in list(self._active_pairs):
            spread_data = self._calculate_spread(pair)
            if spread_data is None:
                continue
            best_spread, buy_spread, sell_spread, mid_price = spread_data

            # 2a. Spread collapsed: rotate pair out, but cancel ONLY idle
            # maker orders. Any executor that already filled its maker leg
            # is left to complete the taker hedge. We mark the pair as
            # "switching" so it stops spawning new executors and is removed
            # from the active set only after all its open executors drain
            # (handled in the periodic-scan block above).
            if best_spread < min_eligible * Decimal("0.5"):
                if pair not in self._switching_pairs:
                    self._switching_pairs.add(pair)
                if pair not in self._pair_force_close_sent:
                    stop_acts = self._stop_idle_executors(pair)
                    if stop_acts:
                        self.logger().info(
                            f"Spread collapsed on {pair}: cancelling "
                            f"{len(stop_acts)} idle executors"
                        )
                        executor_actions.extend(stop_acts)
                    self._pair_force_close_sent.add(pair)
                continue

            # 2b. Marked for switch: send stop only once.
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

            # 2c. Rotate stale unfilled maker orders (not a pair switch).
            executor_actions.extend(self._cancel_stale_idle_executors(pair))

            imbalance = self._imbalance(pair)
            active_buy = self._get_active_buy_executors_by_level(pair)
            active_sell = self._get_active_sell_executors_by_level(pair)

            # 2d. Create missing BUY levels.
            for target_profit, amount_quote in self._parsed_buy_levels:
                if active_buy.get(target_profit):
                    continue
                if imbalance >= self.config.max_executors_imbalance:
                    break
                # Require enough raw spread to cover target + costs on this side.
                if buy_spread < target_profit + self._cost_pct():
                    continue
                executor_actions.append(
                    self._build_executor_action(
                        pair, mid_price, TradeType.BUY, target_profit, amount_quote
                    )
                )

            # 2e. Create missing SELL levels.
            for target_profit, amount_quote in self._parsed_sell_levels:
                if active_sell.get(target_profit):
                    continue
                if imbalance <= -self.config.max_executors_imbalance:
                    break
                if sell_spread < target_profit + self._cost_pct():
                    continue
                executor_actions.append(
                    self._build_executor_action(
                        pair, mid_price, TradeType.SELL, target_profit, amount_quote
                    )
                )

        return executor_actions

    # -------------------------------------------------------- executor build

    def _build_executor_action(
        self,
        pair: str,
        mid_price: Decimal,
        maker_side: TradeType,
        target_profit: Decimal,
        amount_quote: Decimal,
    ) -> CreateExecutorAction:
        # min_profit / max_profit envelope around the target. Kept asymmetric
        # toward max so that if the taker price drifts in our favour we
        # tighten the maker price rather than cancel.
        min_profit = max(target_profit - Decimal("0.001"), Decimal("0"))
        max_profit = target_profit + Decimal("0.003")
        order_amount_base = amount_quote / mid_price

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
        lines.append("  XEMM FAST SCANNER")
        lines.append(f"{'=' * 80}")
        lines.append(
            f"  Maker: {self.config.maker_connector} | Taker: {self.config.taker_connector}"
        )
        lines.append(
            f"  Pool: {len(self._scan_universe)} | Active: "
            f"{', '.join(sorted(self._active_pairs)) or 'None'} | Max: {self.config.max_active_pairs}"
        )
        lines.append(
            f"  Costs (fees+slip): {self._cost_pct() * 100:.3f}% | "
            f"Min eligible raw spread: {self._min_eligible_raw_spread() * 100:.3f}% | "
            f"Scan: {self.config.scan_interval}s | Hold: {self.config.min_holding_time}s"
        )

        lines.append("\n  BUY LEVELS (net target, amount USDT):")
        for i, (p, a) in enumerate(self._parsed_buy_levels, 1):
            lines.append(f"    L{i}: {p * 100:.3f}% | ${a:.0f}")
        lines.append("  SELL LEVELS:")
        for i, (p, a) in enumerate(self._parsed_sell_levels, 1):
            lines.append(f"    L{i}: {p * 100:.3f}% | ${a:.0f}")

        if self._spread_ranking:
            lines.append(f"\n  TOP 15 PAIRS (of {len(self._spread_ranking)}):")
            lines.append(
                f"  {'#':<3} {'Pair':<16} {'Best%':<9} {'Buy%':<9} {'Sell%':<9} {'Status':<10}"
            )
            lines.append(
                f"  {'-' * 3:<3} {'-' * 16:<16} {'-' * 9:<9} {'-' * 9:<9} "
                f"{'-' * 9:<9} {'-' * 10:<10}"
            )
            min_eligible = self._min_eligible_raw_spread()
            for i, (pair, best, buy, sell) in enumerate(self._spread_ranking[:15], 1):
                if pair in self._switching_pairs:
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
                f"  {'ID':<10} {'Pair':<16} {'Side':<5} {'Target%':<9} {'Age':<8}"
            )
            for e in active[:20]:
                pair = e.config.buying_market.trading_pair
                side = "BUY" if e.config.maker_side == TradeType.BUY else "SELL"
                target = f"{e.config.target_profitability * 100:.3f}%"
                age_sec = self._executor_age(e)
                age = f"{age_sec:.0f}s" if age_sec > 0 else "N/A"
                lines.append(f"  {e.id[:8]:<10} {pair:<16} {side:<5} {target:<9} {age:<8}")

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
