"""
XEMM Perp Tiered Scanner v3 — Main Strategy (Entry Point).

XEMMPerpTieredScanner composes managers and orchestrates the
on_tick / determine_executor_actions / format_status cycle.
"""

import asyncio
import importlib
import logging
import os
import time
from decimal import Decimal
from typing import Dict, List, Optional, Set, Tuple

try:
    import aiohttp
    AIOHTTP_AVAILABLE = True
except ImportError:
    AIOHTTP_AVAILABLE = False

from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import (
    OrderType,
    PositionAction,
    PositionMode,
    PriceType,
    TradeType,
)
from hummingbot.strategy.strategy_v2_base import StrategyV2Base
from hummingbot.strategy_v2.executors.data_types import ConnectorPair
from hummingbot.strategy_v2.executors.xemm_executor.data_types import XEMMExecutorConfig
from hummingbot.strategy_v2.models.executor_actions import (
    CreateExecutorAction,
    ExecutorAction,
    StopExecutorAction,
)
from hummingbot.strategy_v2.models.executors import CloseType

from .config import (
    PROFIT_BOUND_LOWER_BPS,
    PROFIT_BOUND_UPPER_BPS,
    XEMMPerpTieredScannerConfig,
    is_perpetual_connector,
)
from .discovery import AIOHTTP_AVAILABLE as DISCOVERY_AIOHTTP_AVAILABLE
from .discovery import discover_pairs_sync
from .hedge_manager import HedgeManager
from .perp_executor import PerpXEMMExecutor
from .position_auditor import PositionAuditor
from .rest_scanner import RestScanner
from .risk_manager import RiskManager
from .spread_engine import SpreadEngine

_log = logging.getLogger("hummingbot.strategy.xemm_perp_v3.main")

# Shutdown flatten: how many rounds of MARKET closes to attempt and how long
# to wait for positions to go flat after each round.
FLATTEN_MAX_ROUNDS = 3
FLATTEN_ROUND_TIMEOUT_S = 10.0
FLATTEN_POLL_INTERVAL_S = 1.0


class XEMMPerpTieredScanner(StrategyV2Base):

    @classmethod
    def init_markets(cls, config: XEMMPerpTieredScannerConfig):
        if not is_perpetual_connector(config.maker_connector):
            raise ValueError(
                f"maker_connector {config.maker_connector!r} must be a perpetual connector. "
                "Use v2_xemm_fast_scanner.py for spot."
            )
        if not is_perpetual_connector(config.taker_connector):
            raise ValueError(
                f"taker_connector {config.taker_connector!r} must be a perpetual connector. "
                "Use v2_xemm_fast_scanner.py for spot."
            )

        excluded = {p.strip().upper() for p in config.excluded_pairs.split(",") if p.strip()}
        extra_ws = set(config.parse_scan_pairs())
        extra_rest = set(config.parse_rest_discovery_pairs())

        if config.auto_discover_pairs:
            all_pairs, spread_rank = discover_pairs_sync(
                config.maker_connector,
                config.taker_connector,
                extra_pairs=(extra_ws | extra_rest) or None,
                vol_filter_top=float(config.volume_filter_top_percentile),
                vol_filter_bottom=float(config.volume_filter_bottom_percentile),
            )
            _log.info(f"[DISCOVERY] Final set: {len(all_pairs)} pairs total.")
            all_pairs -= excluded
            if not all_pairs:
                raise ValueError(
                    "Auto-discovery found 0 common USDT perpetual pairs. "
                    "Check connector names and network connectivity."
                )
            if spread_rank:
                ranked_pairs = [p for p, _ in spread_rank]
                fallback = all_pairs - set(ranked_pairs)
                ranked_pairs.extend(sorted(fallback))
            else:
                ranked_pairs = sorted(all_pairs)
            ws_subset = set(ranked_pairs[: config.max_ws_pairs])
            _log.info(
                f"[DISCOVERY] WS tier (top {len(ws_subset)} by spread): "
                + ", ".join(f"{p}={s*100:.3f}%" for p, s in spread_rank[:10])
            )
        else:
            all_pairs = extra_ws | extra_rest
            if not all_pairs:
                raise ValueError(
                    "auto_discover_pairs=False and no manual pairs specified. "
                    "Provide scan_pairs / rest_discovery_pairs or enable auto_discover_pairs."
                )
            ws_subset = all_pairs

        config.discovered_pairs = all_pairs
        config.rest_only_pairs = all_pairs - ws_subset

        cls.markets = {
            config.maker_connector: ws_subset,
            config.taker_connector: ws_subset,
        }

    def __init__(self, connectors: Dict[str, ConnectorBase], config: XEMMPerpTieredScannerConfig):
        super().__init__(connectors, config)
        self.config: XEMMPerpTieredScannerConfig = config

        self.executor_orchestrator._executor_mapping = {
            **self.executor_orchestrator._executor_mapping,
            "xemm_executor": PerpXEMMExecutor,
        }

        # --- Managers ---
        self._spread_engine = SpreadEngine(config, self.market_data_provider, self.logger())
        self._rest_scanner = RestScanner(config, connectors, self.logger(), self._spread_engine.symbol_map)
        self._hedge_manager = HedgeManager(
            config, connectors, self.market_data_provider,
            self._spread_engine, self.logger(),
        )
        self._risk_manager = RiskManager(config, connectors, self.logger())
        self._position_auditor = PositionAuditor(connectors, self.logger())

        # --- Internal state ---
        all_registered: Set[str] = set()
        for pairs in self.markets.values():
            all_registered |= pairs

        self._spread_engine.ws_universe = sorted(all_registered)
        self._all_discovered_pairs: Set[str] = self.config.discovered_pairs or all_registered
        rest_only: Set[str] = self.config.rest_only_pairs or set()
        self._spread_engine.rest_universe = sorted(rest_only)

        self._last_scan_ts: float = 0.0

        self._active_pairs: Set[str] = set()
        self._switching_pairs: Set[str] = set()
        self._pair_activated_ts: Dict[str, float] = {}
        self._pair_force_close_sent: Set[str] = set()
        self._failed_setup_pairs: Dict[str, float] = {}

        self._initial_setting_applied: bool = False
        self._tick_counter: int = 0
        self._setup_pairs: Set[str] = set()
        self._ob_subscribed_pairs: Set[str] = set()
        self._pending_ob_subscriptions: Set[str] = set()
        self._ob_subscribe_task: Optional[asyncio.Task] = None
        self._rest_scan_task: Optional[asyncio.Task] = None
        self._rest_scan_restart_ts: float = 0

    # --------------------------------------------------- initial setup

    def apply_initial_setting(self):
        if self.config.lazy_setup:
            self._risk_manager.apply_position_mode()
            self.logger().info(
                f"[LAZY SETUP] Position mode set. Leverage will be configured "
                f"per-pair when activated (only {self.config.max_active_pairs} pairs "
                f"at a time instead of {len(self._all_discovered_pairs)})."
            )
        else:
            self._setup_pairs = self._risk_manager.apply_full_setup(self._all_discovered_pairs)
        self._initial_setting_applied = True

    def _set_margin_mode_for_pair(self, trading_pair: str):
        for connector_name in (self.config.maker_connector, self.config.taker_connector):
            if "bitget" not in connector_name.lower():
                continue
            connector = self.connectors.get(connector_name)
            if connector is None:
                continue
            margin_mode_enum = self._resolve_margin_mode_enum(connector, self.config.margin_mode)
            if margin_mode_enum is None:
                continue
            asyncio.ensure_future(
                self._safe_async_task(
                    self._set_single_pair_margin_mode_bitget(
                        connector, connector_name, trading_pair, margin_mode_enum
                    ),
                    f"_set_margin_mode_for_pair:{connector_name}:{trading_pair}"
                )
            )

    @staticmethod
    def _resolve_margin_mode_enum(connector, desired_mode: str):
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

    async def _set_single_pair_margin_mode_bitget(self, connector, connector_name, trading_pair, mode):
        try:
            from hummingbot.connector.derivative.bitget_perpetual import (
                bitget_perpetual_constants as CONSTANTS,
            )
            margin_mode_str = CONSTANTS.MARGIN_MODE_TYPES.get(mode, "crossed")
            exchange_symbol = await self._rest_scanner.resolve_exchange_symbol(connector_name, trading_pair)
            product_type = await connector.product_type_associated_to_trading_pair(trading_pair)
            margin_coin = connector.get_buy_collateral_token(trading_pair)

            response = await connector._api_post(
                path_url=CONSTANTS.SET_MARGIN_MODE_ENDPOINT,
                data={
                    "symbol": exchange_symbol,
                    "productType": product_type,
                    "marginMode": margin_mode_str,
                    "marginCoin": margin_coin,
                },
                is_auth_required=True,
            )

            code = response.get("code")
            if code == CONSTANTS.RET_CODE_OK:
                self.logger().info(
                    f"[MARGIN MODE] {connector_name} {trading_pair}: set to {margin_mode_str}"
                )
            else:
                already_ok = (
                    "same as current" in str(response.get("msg", "")).lower()
                    or "no need" in str(response.get("msg", "")).lower()
                )
                if already_ok:
                    self.logger().debug(
                        f"[MARGIN MODE] {connector_name} {trading_pair}: already {margin_mode_str}"
                    )
                else:
                    self.logger().warning(
                        f"[MARGIN MODE] {connector_name} {trading_pair}: "
                        f"failed (code={code}, msg={response.get('msg', '')})"
                    )
        except Exception as e:
            self.logger().warning(
                f"[MARGIN MODE] {connector_name} {trading_pair}: error: {e}"
            )

    async def _safe_async_task(self, coro, task_name: str = "unknown"):
        try:
            return await coro
        except asyncio.CancelledError:
            self.logger().debug(f"[ASYNC-TASK] {task_name} cancelled")
            raise
        except Exception as e:
            self.logger().error(f"[ASYNC-TASK] {task_name} failed with exception: {e}", exc_info=True)
            raise

    # --------------------------------------------------- dynamic OB subscription

    async def _subscribe_orderbooks(self, pairs: Set[str]) -> None:
        if not pairs:
            return
        for pair in pairs:
            try:
                ok_maker = await self.market_data_provider.initialize_order_book(
                    self.config.maker_connector, pair
                )
                ok_taker = await self.market_data_provider.initialize_order_book(
                    self.config.taker_connector, pair
                )
                if ok_maker and ok_taker:
                    self._ob_subscribed_pairs.add(pair)
                    self.logger().info(
                        f"[OB-SUB] {pair}: orderbook subscribed on both connectors"
                    )
                else:
                    self.logger().warning(
                        f"[OB-SUB] {pair}: subscription failed "
                        f"(maker={ok_maker}, taker={ok_taker})"
                    )
            except Exception as e:
                self.logger().error(f"[OB-SUB] {pair}: {e}")

    # --------------------------------------------------- on_tick

    def on_tick(self):
        if self._is_stop_triggered:
            return
        self._tick_counter += 1
        if not self.market_data_provider.ready:
            if self._tick_counter % 60 == 0:
                self.logger().warning(
                    "market_data_provider not ready -- skipping tick. "
                    f"Connectors: maker={self.config.maker_connector}, taker={self.config.taker_connector}"
                )
            return
        self.update_executors_info()

        # Risk checks
        self._risk_manager.validate_perp_setup(
            self._tick_counter, self._setup_pairs, self.config.lazy_setup
        )
        self._position_auditor.audit_positions()

        executors = self.get_all_executors()
        now = self.current_timestamp

        # Feed the lead-lag close gate (no-op unless close_leadlag_gate_enabled).
        self._hedge_manager.record_mids(now)
        self._hedge_manager.close_hedges_by_executable_pnl(
            executors, now, tick_shift=self.config.close_limit_tick_shift,
        )
        self._hedge_manager.monitor_and_cancel_stale_close_orders(now)
        self._hedge_manager.monitor_hanging_hedges(executors, now)
        honest_pnl = (
            self._hedge_manager.realized_pnl_quote_total
            + self._hedge_manager.unrealized_pnl_quote()
        )
        self._risk_manager.check_drawdown(honest_pnl, now)
        self._risk_manager.check_consecutive_order_failures(executors, now)

        # Check quarantine kill-switch
        if (
            self._hedge_manager.quarantine_events
            and len(self._hedge_manager.quarantine_events) >= (self.config.max_quarantines_per_hour or 0)
            and not (self._risk_manager.trading_halted and self._risk_manager.halt_reason == "kill_switch")
        ):
            self._risk_manager.trading_halted = True
            self._risk_manager.halt_reason = "kill_switch"
            self.logger().critical(
                f"[KILL-SWITCH] {len(self._hedge_manager.quarantine_events)} pair quarantines "
                f"within 1h >= {self.config.max_quarantines_per_hour}. Halting NEW orders on ALL pairs."
            )

        # REST scanner management
        if self._spread_engine.rest_universe and DISCOVERY_AIOHTTP_AVAILABLE:
            if self._rest_scan_task is not None and self._rest_scan_task.done():
                try:
                    self._rest_scan_task.result()
                except Exception as exc:
                    self.logger().error(f"[REST SCAN] Background task crashed: {exc}")
                self._rest_scan_task = None
                self._rest_scan_restart_ts = time.time()
            if (
                self._rest_scan_task is None
                and time.time() - self._rest_scan_restart_ts >= 30
            ):
                self._rest_scan_task = asyncio.ensure_future(
                    self._safe_async_task(
                        self._rest_scanner.start_scan_loop(
                            self._spread_engine.rest_universe,
                            lambda: self._is_stop_triggered,
                        ),
                        "_rest_scan_loop"
                    )
                )

        # Pending OB subscriptions
        if self._pending_ob_subscriptions and (
            self._ob_subscribe_task is None or self._ob_subscribe_task.done()
        ):
            if self._ob_subscribe_task is not None:
                try:
                    self._ob_subscribe_task.result()
                except Exception as exc:
                    self.logger().error(f"[OB-SUB] Subscription task crashed: {exc}")
            pending = set(self._pending_ob_subscriptions)
            self._pending_ob_subscriptions.clear()
            self._ob_subscribe_task = asyncio.ensure_future(
                self._safe_async_task(
                    self._subscribe_orderbooks(pending),
                    f"_subscribe_orderbooks:{len(pending)}_pairs"
                )
            )

        actions = self.determine_executor_actions()
        if actions:
            self.logger().info(f"on_tick: executing {len(actions)} executor action(s)")
        for action in actions:
            self.executor_orchestrator.execute_action(action)

    # --------------------------------------------------- fill capture (close PnL)

    def did_fill_order(self, event) -> None:
        """Route fills of HedgeManager's close orders into realized-PnL accounting.

        Close legs are placed directly on the connectors (not via any executor), so
        their fills only surface here. HedgeManager ignores any order_id it didn't
        register as a close order, so entry/executor fills pass through harmlessly.
        """
        try:
            self._hedge_manager.record_close_fill(
                getattr(event, "order_id", None),
                getattr(event, "price", None),
                getattr(event, "amount", None),
                getattr(event, "trade_type", None),
                fee_quote=self._fill_fee_in_quote(event),
            )
        except Exception as ex:
            self.logger().debug(f"[FILL-CAPTURE] {ex}")

    @staticmethod
    def _fill_fee_in_quote(event) -> Optional[Decimal]:
        """What the exchange actually charged for this fill, in quote currency.

        Returns None when the fee is denominated in some other token, so the
        caller falls back to its rate estimate rather than undercounting.
        """
        fee = getattr(event, "trade_fee", None)
        if fee is None:
            return None
        try:
            quote = event.trading_pair.split("-")[-1]
            total = Decimal("0")
            for flat in getattr(fee, "flat_fees", None) or []:
                if flat.token != quote:
                    return None
                total += Decimal(str(flat.amount))
            pct = Decimal(str(getattr(fee, "percent", 0) or 0))
            if pct > 0:
                total += pct * Decimal(str(event.price)) * Decimal(str(event.amount))
            return total
        except Exception:
            return None

    # --------------------------------------------------- determine_executor_actions

    def determine_executor_actions(self) -> List[ExecutorAction]:
        executor_actions: List[ExecutorAction] = []
        now = self.current_timestamp

        if now - self._last_scan_ts >= self.config.scan_interval:
            self._spread_engine.scan_and_rank_pairs(
                self._rest_scanner.rest_ticker_cache,
                set(self._hedge_manager.quarantined_pairs.keys()),
                now,
            )
            self._last_scan_ts = now

            if not self._risk_manager.trading_halted:
                # Clean up expired failed setup pairs
                cooldown = float(self.config.failed_setup_cooldown_sec)
                expired = [p for p, ts in list(self._failed_setup_pairs.items()) if now - ts >= cooldown]
                for p in expired:
                    self._failed_setup_pairs.pop(p, None)

                # Combine quarantine and failed setups
                ignored_pairs = set(self._hedge_manager.quarantined_pairs.keys()) | set(self._failed_setup_pairs.keys())

                to_add, to_switch_out, rest_needing_ob = self._spread_engine.get_top_pairs(
                    self._active_pairs,
                    self._switching_pairs,
                    self._pair_activated_ts,
                    ignored_pairs,
                    now,
                )
                for new_pair in to_add:
                    if self.config.lazy_setup:
                        if not self._risk_manager.lazy_setup_pair(new_pair, self._setup_pairs):
                            self.logger().warning(f"Skipping {new_pair}: lazy setup failed")
                            self._failed_setup_pairs[new_pair] = now
                            continue
                        self._set_margin_mode_for_pair(new_pair)
                    self._active_pairs.add(new_pair)
                    self._pair_activated_ts[new_pair] = now
                    self._pair_force_close_sent.discard(new_pair)
                for pair in to_switch_out:
                    self._switching_pairs.add(pair)

                for pair in rest_needing_ob:
                    if pair not in self._ob_subscribed_pairs:
                        self._pending_ob_subscriptions.add(pair)

            finished_switching: Set[str] = set()
            for pair in self._switching_pairs:
                if not self._get_active_executors_for_pair(pair):
                    finished_switching.add(pair)
                    self._active_pairs.discard(pair)
                    self._pair_force_close_sent.discard(pair)
            self._switching_pairs -= finished_switching

        imbalance_cap = self._spread_engine.imbalance_cap()

        for pair in list(self._active_pairs):
            spread_data = self._spread_engine.calculate_spread(pair)
            has_ws_data = spread_data is not None
            if spread_data is None and pair in self._spread_engine.rest_universe:
                spread_data = self._spread_engine.calculate_spread_from_rest_sync(
                    pair, self._rest_scanner.rest_ticker_cache
                )
            if spread_data is None:
                continue
            best_spread, buy_spread, sell_spread, mid_price = spread_data

            min_eligible = self._spread_engine.min_eligible_raw_spread(pair)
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

            if self._risk_manager.trading_halted:
                continue
            if pair in self._hedge_manager.quarantined_pairs:
                continue
            if not has_ws_data:
                continue

            notional_imbalance = self._notional_imbalance(pair)
            buy_cost = self._spread_engine.cost_pct(pair, TradeType.BUY)
            sell_cost = self._spread_engine.cost_pct(pair, TradeType.SELL)
            active_buy = self._get_active_buy_executors_by_level(pair)
            active_sell = self._get_active_sell_executors_by_level(pair)

            for target_profit, amount_quote in self._spread_engine.parsed_buy_levels:
                if active_buy.get(target_profit):
                    continue
                if notional_imbalance >= imbalance_cap:
                    break
                if buy_spread < target_profit + buy_cost:
                    continue
                level_notional = self._spread_engine.level_notional(TradeType.BUY, amount_quote)
                amount_base = level_notional / mid_price
                if not self._spread_engine.taker_depth_ok(pair, TradeType.BUY, amount_base):
                    continue
                executor_actions.append(
                    self._build_executor_action(
                        pair, mid_price, TradeType.BUY, target_profit,
                        amount_quote, amount_base,
                    )
                )

            for target_profit, amount_quote in self._spread_engine.parsed_sell_levels:
                if active_sell.get(target_profit):
                    continue
                if notional_imbalance <= -imbalance_cap:
                    break
                if sell_spread < target_profit + sell_cost:
                    continue
                level_notional = self._spread_engine.level_notional(TradeType.SELL, amount_quote)
                amount_base = level_notional / mid_price
                if not self._spread_engine.taker_depth_ok(pair, TradeType.SELL, amount_base):
                    continue
                executor_actions.append(
                    self._build_executor_action(
                        pair, mid_price, TradeType.SELL, target_profit,
                        amount_quote, amount_base,
                    )
                )

        return executor_actions

    # --------------------------------------------------- executor helpers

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
        for target_profit, _ in self._spread_engine.parsed_buy_levels:
            result[target_profit] = [
                e for e in actives
                if Decimal(str(e.config.target_profitability)) == target_profit
            ]
        return result

    def _get_active_sell_executors_by_level(self, trading_pair: str) -> Dict[Decimal, list]:
        result: Dict[Decimal, list] = {}
        actives = [
            e for e in self._get_active_executors_for_pair(trading_pair)
            if e.config.maker_side == TradeType.SELL
        ]
        for target_profit, _ in self._spread_engine.parsed_sell_levels:
            result[target_profit] = [
                e for e in actives
                if Decimal(str(e.config.target_profitability)) == target_profit
            ]
        return result

    @staticmethod
    def _executor_has_filled(e) -> bool:
        return HedgeManager.executor_has_filled(e)

    def _stop_idle_executors(self, trading_pair: str) -> List[StopExecutorAction]:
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
                f"Cancelling stale idle executor {e.id[:8]} for {trading_pair} (age={age:.0f}s)"
            )
            actions.append(StopExecutorAction(executor_id=e.id))
        return actions

    def _notional_imbalance(self, trading_pair: str) -> Decimal:
        buy_filled = Decimal("0")
        sell_filled = Decimal("0")
        for e in self._get_executors_for_pair(trading_pair):
            if not self._executor_has_filled(e):
                continue
            v = HedgeManager.filled_notional(e)
            if e.config.maker_side == TradeType.BUY:
                buy_filled += v
            else:
                sell_filled += v
        return buy_filled - sell_filled

    def _build_executor_action(
        self,
        pair: str,
        mid_price: Decimal,
        maker_side: TradeType,
        target_profit: Decimal,
        amount_quote: Decimal,
        order_amount_base: Optional[Decimal] = None,
    ) -> CreateExecutorAction:
        min_profit = max(target_profit - PROFIT_BOUND_LOWER_BPS, Decimal("0"))
        max_profit = target_profit + PROFIT_BOUND_UPPER_BPS
        if order_amount_base is None:
            level_notional = self._spread_engine.level_notional(maker_side, amount_quote)
            order_amount_base = level_notional / mid_price

        if maker_side == TradeType.BUY:
            buying = ConnectorPair(connector_name=self.config.maker_connector, trading_pair=pair)
            selling = ConnectorPair(connector_name=self.config.taker_connector, trading_pair=pair)
        else:
            buying = ConnectorPair(connector_name=self.config.taker_connector, trading_pair=pair)
            selling = ConnectorPair(connector_name=self.config.maker_connector, trading_pair=pair)

        exec_config = XEMMExecutorConfig(
            timestamp=float(self.current_timestamp),
            buying_market=buying,
            selling_market=selling,
            maker_side=maker_side,
            order_amount=order_amount_base,
            min_profitability=min_profit,
            target_profitability=target_profit,
            max_profitability=max_profit,
        )
        return CreateExecutorAction(executor_config=exec_config)

    # --------------------------------------------------- on_stop

    async def on_stop(self):
        try:
            snapshot = self._position_auditor.snapshot_positions()
            self.logger().warning(
                f"[POS-AUDIT-STOP-BEFORE] Positions at shutdown: "
                f"{self._position_auditor.format_pos_snapshot(snapshot)}"
            )
            if self._hedge_manager.pending_close_orders:
                for oid, info in self._hedge_manager.pending_close_orders.items():
                    self.logger().warning(
                        f"[POS-AUDIT-STOP-BEFORE] Pending close order: {oid[:12]} "
                        f"cn={info['cn']} pair={info['pair']} side={info['side']}"
                    )
        except Exception as ex:
            self.logger().warning(f"[POS-AUDIT-STOP-BEFORE] Error: {ex}")

        self.logger().info("[STOP] Stopping all active executors...")
        for e in self.filter_executors(self.get_all_executors(), lambda ei: not ei.is_done):
            try:
                self.executor_orchestrator.execute_action(
                    StopExecutorAction(executor_id=e.id)
                )
            except Exception as ex:
                self.logger().warning(f"[STOP] Could not stop executor {str(e.id)[:8]}: {ex}")

        await self._rest_scanner.stop()

        if self.config.flatten_on_stop:
            try:
                await self._flatten_all_positions()
            except Exception as ex:
                self.logger().error(f"[STOP-FLATTEN] Unexpected error: {ex}")
        else:
            self.logger().warning(
                "[STOP-FLATTEN] flatten_on_stop=False: keeping positions open. "
                "NOTE: hedge_manager will NOT manage them after restart - close manually"
            )

        try:
            snapshot = self._position_auditor.snapshot_positions()
            self.logger().warning(
                f"[POS-AUDIT-STOP-AFTER] Positions after cleanup: "
                f"{self._position_auditor.format_pos_snapshot(snapshot)}"
            )
        except Exception as ex:
            self.logger().warning(f"[POS-AUDIT-STOP-AFTER] Error: {ex}")

        await super().on_stop()

    # --------------------------------------------------- shutdown flatten

    async def _flatten_all_positions(self) -> None:
        """Force-close every open position with MARKET orders and wait until flat."""
        for cn, connector in self.connectors.items():
            for oid, order in list(getattr(connector, "in_flight_orders", {}).items()):
                try:
                    connector.cancel(order.trading_pair, oid)
                    self.logger().info(f"[STOP-FLATTEN] Cancelled open order {oid[:12]} on {cn} {order.trading_pair}")
                except Exception as ex:
                    self.logger().warning(f"[STOP-FLATTEN] Could not cancel {oid[:12]} on {cn}: {ex}")
        await asyncio.sleep(1.0)

        for round_num in range(1, FLATTEN_MAX_ROUNDS + 1):
            open_positions = self._collect_open_positions()
            if not open_positions:
                self.logger().info("[STOP-FLATTEN] All positions flat.")
                return
            self.logger().warning(
                f"[STOP-FLATTEN] Round {round_num}/{FLATTEN_MAX_ROUNDS}: "
                f"closing {len(open_positions)} position(s)"
            )
            for cn, pair, amount, entry_price in open_positions:
                self._send_market_close(cn, pair, amount, entry_price)

            deadline = time.time() + FLATTEN_ROUND_TIMEOUT_S
            while time.time() < deadline:
                await asyncio.sleep(FLATTEN_POLL_INTERVAL_S)
                if not self._collect_open_positions():
                    self.logger().info("[STOP-FLATTEN] All positions flat.")
                    return

        remaining = self._position_auditor.snapshot_positions()
        self.logger().error(
            f"[STOP-FLATTEN] Gave up after {FLATTEN_MAX_ROUNDS} rounds. Remaining: "
            f"{self._position_auditor.format_pos_snapshot(remaining)}. Close manually on the exchange!"
        )

    def _collect_open_positions(self) -> List[Tuple[str, str, Decimal, Decimal]]:
        """Returns (connector_name, trading_pair, signed_amount, entry_price) for every open position."""
        positions: List[Tuple[str, str, Decimal, Decimal]] = []
        for cn, connector in self.connectors.items():
            if not hasattr(connector, "account_positions"):
                continue
            for pos in connector.account_positions.values():
                amount = Decimal(str(pos.amount))
                if abs(amount) > Decimal("1e-8"):
                    positions.append((cn, pos.trading_pair, amount, Decimal(str(pos.entry_price))))
        return positions

    def _send_market_close(self, cn: str, pair: str, amount: Decimal, entry_price: Decimal) -> None:
        connector = self.connectors[cn]
        trade_type = TradeType.SELL if amount > 0 else TradeType.BUY
        close_amt = abs(amount)
        try:
            q_amt = connector.quantize_order_amount(pair, close_amt)
            if q_amt > 0:
                close_amt = q_amt
            else:
                self.logger().warning(
                    f"[STOP-FLATTEN] {pair} on {cn}: amount {close_amt} is below min order size (dust), skipping"
                )
                return
        except Exception:
            pass

        # Reference price required so Binance's f"{price:f}" can't crash
        # (see hedge_manager taker-close). Orderbook may be gone for
        # deactivated pairs -> fall back to entry price.
        px_type = PriceType.BestBid if trade_type == TradeType.SELL else PriceType.BestAsk
        ref_px = self._safe_price(cn, pair, px_type) or self._safe_price(cn, pair, PriceType.MidPrice) or entry_price

        try:
            if trade_type == TradeType.BUY:
                oid = connector.buy(
                    pair, close_amt, order_type=OrderType.MARKET, price=ref_px,
                    position_action=PositionAction.CLOSE,
                )
            else:
                oid = connector.sell(
                    pair, close_amt, order_type=OrderType.MARKET, price=ref_px,
                    position_action=PositionAction.CLOSE,
                )
            self.logger().warning(
                f"[STOP-FLATTEN] {trade_type.name} CLOSE {pair} on {cn} amt={close_amt} -> oid={oid[:12]}"
            )
        except Exception as ex:
            self.logger().error(f"[STOP-FLATTEN] Failed to close {pair} on {cn}: {ex}")

    def _safe_price(self, cn: str, pair: str, price_type: PriceType) -> Optional[Decimal]:
        try:
            px = self.market_data_provider.get_price_by_type(cn, pair, price_type)
            if px and px > 0:
                return Decimal(str(px))
        except Exception:
            pass
        return None

    # --------------------------------------------------- format_status

    def format_status(self) -> str:
        original = super().format_status()
        lines: List[str] = []
        lines.append(f"\n{'=' * 90}")
        lines.append("  XEMM PERPETUAL TIERED SCANNER V3 (modular)")
        lines.append(f"{'=' * 90}")
        lines.append(
            f"  Maker: {self.config.maker_connector} | Taker: {self.config.taker_connector}"
        )
        lines.append(
            f"  Leverage: {self.config.leverage}x | Position mode: {self.config.position_mode.value} "
            f"| Margin mode: {self.config.margin_mode}"
        )
        se = self._spread_engine
        rm = self._risk_manager
        hm = self._hedge_manager

        total_notional = se.total_notional_budget()
        per_pair = total_notional / Decimal(self.config.max_active_pairs)
        per_side = per_pair / Decimal("2")
        lines.append(
            f"  Budget: margin ${self.config.total_amount_quote:.2f} x "
            f"{self.config.leverage}x x {self.config.budget_utilization * 100:.0f}% = "
            f"${total_notional:.2f} notional"
        )
        lines.append(
            f"  Per pair: ${per_pair:.2f} (BUY ${per_side:.2f} + SELL ${per_side:.2f})"
        )
        lines.append(
            f"  Discovery: auto={self.config.auto_discover_pairs} | "
            f"Total={len(self._all_discovered_pairs)} pairs "
            f"(WS={len(se.ws_universe)} + REST={len(se.rest_universe)}) | "
            f"Active: {', '.join(sorted(self._active_pairs)) or 'None'} | "
            f"Max: {self.config.max_active_pairs}"
        )
        lines.append(
            f"  Lazy setup: {self.config.lazy_setup} | "
            f"Setup done: {len(self._setup_pairs)}/{len(self._all_discovered_pairs)} | "
            f"Auto-promote: {self.config.auto_promote}"
        )
        lines.append(
            f"  Costs (mkr+tkr+slip+fund): {se.cost_pct() * 100:.3f}% | "
            f"Min eligible spread: {se.min_eligible_raw_spread() * 100:.3f}% | "
            f"Scan: WS={self.config.scan_interval}s REST={self.config.rest_scan_interval}s"
        )

        halt_str = f"HALTED ({rm.halt_reason})" if rm.trading_halted else "OK"
        setup_str = (
            "VALIDATED" if rm.perp_setup_validated
            else ("FAILED" if rm.perp_setup_failed else "pending")
        )
        realized = hm.realized_pnl_quote_total
        unrealized = hm.unrealized_pnl_quote()
        equity_pnl = realized + unrealized
        dd_threshold = -self.config.total_amount_quote * self.config.max_drawdown_pct
        rest_age = time.time() - self._rest_scanner.last_rest_scan_ts if self._rest_scanner.last_rest_scan_ts > 0 else -1
        lines.append(
            f"  Trading: {halt_str} | Perp setup: {setup_str} | "
            f"Equity PnL: {float(equity_pnl):+.4f} USDT (DD halt @ {dd_threshold:.2f}) | "
            f"Hanging: {len(hm.hanging_hedge_executor_ids)}"
        )
        lines.append(
            f"  Imbalance cap: ${se.imbalance_cap():.2f} per pair | "
            f"Mark-div cutoff: {self.config.max_mark_divergence_pct * 100:.3f}% | "
            f"Lead-lag gate: {'ON' if self.config.close_leadlag_gate_enabled else 'off'}"
        )
        lines.append(
            f"  REST scan: {'active' if (self._rest_scan_task and not self._rest_scan_task.done()) else 'off'} | "
            f"Last: {rest_age:.0f}s ago | Errors: {self._rest_scanner.rest_errors} | "
            f"Promoted: {len(se.rest_promoted_pairs)} | "
            f"OB-sub: {len(self._ob_subscribed_pairs)} pending: {len(self._pending_ob_subscriptions)}"
        )
        if hm.quarantined_pairs or hm.quarantine_events:
            now = self.current_timestamp
            recent_q = [t for t in hm.quarantine_events if now - t <= 3600]
            q_pairs = ", ".join(sorted(hm.quarantined_pairs)) or "-"
            lines.append(
                f"  QUARANTINED ({len(hm.quarantined_pairs)}): {q_pairs} | "
                f"Events 1h: {len(recent_q)}/{self.config.max_quarantines_per_hour}"
            )

        lines.append("\n  BUY LEVELS (net target, weight -> USDT notional):")
        for i, (p, w) in enumerate(se.parsed_buy_levels, 1):
            notional = se.level_notional(TradeType.BUY, w)
            lines.append(f"    L{i}: {p * 100:.3f}% | w={w:g} -> ${notional:.2f}")
        lines.append("  SELL LEVELS:")
        for i, (p, w) in enumerate(se.parsed_sell_levels, 1):
            notional = se.level_notional(TradeType.SELL, w)
            lines.append(f"    L{i}: {p * 100:.3f}% | w={w:g} -> ${notional:.2f}")

        if se.spread_ranking:
            ws_ranked = [(p, b, buy, sell) for p, b, buy, sell, t in se.spread_ranking if t == "WS"]
            rest_ranked = [(p, b, buy, sell) for p, b, buy, sell, t in se.spread_ranking if t == "REST"]

            if ws_ranked:
                lines.append(f"\n  WS TIER TOP 15 (of {len(ws_ranked)}):")
                lines.append(
                    f"  {'#':<3} {'Pair':<16} {'Best%':<9} {'Buy%':<9} {'Sell%':<9} {'Status':<10}"
                )
                lines.append(
                    f"  {'-' * 3:<3} {'-' * 16:<16} {'-' * 9:<9} {'-' * 9:<9} "
                    f"{'-' * 9:<9} {'-' * 10:<10}"
                )
                for i, (pair, best, buy, sell) in enumerate(ws_ranked[:15], 1):
                    min_eligible = se.min_eligible_raw_spread(pair)
                    if pair in hm.quarantined_pairs:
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

            if rest_ranked:
                lines.append(f"\n  REST TIER TOP 15 (of {len(rest_ranked)}):")
                lines.append(
                    f"  {'#':<3} {'Pair':<16} {'Best%':<9} {'Buy%':<9} {'Sell%':<9} {'Note':<10}"
                )
                for i, (pair, best, buy, sell) in enumerate(rest_ranked[:15], 1):
                    min_eligible = se.min_eligible_raw_spread(pair)
                    if pair in se.rest_promoted_pairs:
                        note = "PROMOTED"
                    elif best >= min_eligible:
                        note = "ELIGIBLE*"
                    else:
                        note = "-"
                    lines.append(
                        f"  {i:<3} {pair:<16} {best * 100:>6.3f}%  "
                        f"{buy * 100:>6.3f}%  {sell * 100:>6.3f}%  {note:<10}"
                    )
                lines.append(
                    "  * ELIGIBLE REST pairs: add to scan_pairs and restart to trade"
                )

        all_execs = self.get_all_executors()
        active = [e for e in all_execs if not e.is_done]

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
                marker = "!HEDGE" if e.id in hm.hanging_hedge_executor_ids else ""
                lines.append(
                    f"  {str(e.id)[:8]:<10} {pair:<16} {side:<5} {target:<9} {age:<8} "
                    f"{status_name:<14} {marker}"
                )

        # --- Honest PnL accounting ------------------------------------------------
        # This strategy closes positions via raw connector orders OUTSIDE any
        # executor, so executor.net_pnl_quote captures only the locked ENTRY spread
        # (structurally ~positive, ignores the close). The realized line below is the
        # real round-trip PnL rebuilt from actual close fills (fees included); the
        # unrealized line is the exchange MTM of still-open hedges. The drawdown
        # halt is fed realized+unrealized, not the entry spread.
        locked_entry = rm.realized_pnl_quote(self.get_all_executors())
        n_closed = hm.realized_hedge_count
        n_open = len(hm.completed_hedges) + len(hm.settling)
        lines.append("\n  PnL (honest accounting):")
        lines.append(
            f"    Realized (closed hedges)  : {float(realized):+.4f} USDT  "
            f"over {n_closed} hedges  [round-trip, fees incl.]"
        )
        lines.append(
            f"    Unrealized (open hedges)  : {float(unrealized):+.4f} USDT  "
            f"over {n_open} open  [exchange MTM]"
        )
        lines.append(
            f"    = Equity PnL              : {float(equity_pnl):+.4f} USDT  (drives DD halt)"
        )
        lines.append(
            f"    Locked entry spread (info): {float(locked_entry):+.4f} USDT  "
            f"[NOT profit - entry leg only, ignores close]"
        )

        lines.append(f"{'=' * 90}\n")
        return original + "\n".join(lines)
