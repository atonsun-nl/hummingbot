"""
XEMM Perp Tiered Scanner v4 — Main Strategy (Entry Point).

XEMMPerpTieredScanner composes managers and orchestrates the
on_tick / determine_executor_actions / format_status cycle.
"""

import asyncio
import importlib
import logging
import time
from decimal import Decimal
from typing import Dict, List, Optional, Set, Tuple

from hummingbot import root_path
from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import OrderType, PositionAction, PositionMode, PriceType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder
from hummingbot.core.data_type.order_candidate import PerpetualOrderCandidate
from hummingbot.core.event.event_forwarder import EventForwarder
from hummingbot.core.event.events import MarketEvent
from hummingbot.strategy.strategy_v2_base import StrategyV2Base
from hummingbot.strategy_v2.executors.data_types import ConnectorPair
from hummingbot.strategy_v2.executors.xemm_executor.data_types import XEMMExecutorConfig
from hummingbot.strategy_v2.models.executor_actions import CreateExecutorAction, ExecutorAction, StopExecutorAction

from .bybit_adapter import install_bybit_runtime_fixes
from .config import PROFIT_BOUND_LOWER_BPS, PROFIT_BOUND_UPPER_BPS, XEMMPerpTieredScannerConfig, is_perpetual_connector
from .discovery import AIOHTTP_AVAILABLE as DISCOVERY_AIOHTTP_AVAILABLE, discover_pairs_sync
from .execution_math import common_base_amount, is_lighter, quote_to_usdt, round_trip_projection, scanner_pair, venue_pair
from .funding_carry import FundingCarryEngine
from .hedge_manager import HedgeManager
from .perp_executor import PerpXEMMExecutor
from .position_auditor import PositionAuditor
from .rest_scanner import RestScanner
from .risk_manager import RiskManager
from .spread_engine import SpreadEngine

_log = logging.getLogger("hummingbot.strategy.xemm_perp_v4.main")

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

        names = (config.maker_connector, config.taker_connector)
        lighter = next((cn for cn in names if is_lighter(cn)), None)
        if lighter and (config.position_mode != PositionMode.ONEWAY or config.margin_mode.upper() != "CROSS"):
            raise ValueError("Lighter requires position_mode=ONEWAY and margin_mode=CROSS.")

        excluded = {p.strip().upper() for p in config.excluded_pairs.split(",") if p.strip()}
        extra_ws = set(config.parse_scan_pairs())
        extra_rest = set(config.parse_rest_discovery_pairs())
        if lighter:
            excluded = {scanner_pair(lighter, pair) for pair in excluded}
            extra_ws = {scanner_pair(lighter, pair) for pair in extra_ws}
            extra_rest = {scanner_pair(lighter, pair) for pair in extra_rest}

        if config.auto_discover_pairs:
            all_pairs, spread_rank = discover_pairs_sync(
                config.maker_connector,
                config.taker_connector,
                extra_pairs=(extra_ws | extra_rest) or None,
                vol_filter_top=float(config.volume_filter_top_percentile),
                vol_filter_bottom=float(config.volume_filter_bottom_percentile),
            )
            _log.info(f"[DISCOVERY] Final set: {len(all_pairs)} pairs total.")
            if lighter:
                all_pairs = {scanner_pair(lighter, pair) for pair in all_pairs}
                spread_rank = [(scanner_pair(lighter, pair), spread) for pair, spread in spread_rank]
            all_pairs -= excluded
            spread_rank = [(pair, spread) for pair, spread in spread_rank if pair in all_pairs]
            if not all_pairs:
                raise ValueError(
                    "Auto-discovery found 0 common USDT perpetual pairs. "
                    "Check connector names and network connectivity."
                )
            if spread_rank:
                ranked_pairs = list(dict.fromkeys(p for p, _ in spread_rank))
                fallback = all_pairs - set(ranked_pairs)
                ranked_pairs.extend(sorted(fallback))
            else:
                ranked_pairs = sorted(all_pairs)
            ws_subset = set(ranked_pairs[: config.max_ws_pairs])
            _log.info(
                f"[DISCOVERY] WS tier (top {len(ws_subset)} by spread): "
                + ", ".join(f"{p}={s * 100:.3f}%" for p, s in spread_rank[:10])
            )
        else:
            all_pairs = (extra_ws | extra_rest) - excluded
            if not all_pairs:
                raise ValueError(
                    "auto_discover_pairs=False and no manual pairs specified. "
                    "Provide scan_pairs / rest_discovery_pairs or enable auto_discover_pairs."
                )
            ws_subset = set(sorted(all_pairs)[:config.max_ws_pairs])

        config.discovered_pairs = all_pairs
        config.rest_only_pairs = all_pairs - ws_subset

        cls.markets = {cn: {venue_pair(cn, pair) for pair in ws_subset} for cn in names}

    def __init__(self, connectors: Dict[str, ConnectorBase], config: XEMMPerpTieredScannerConfig):
        super().__init__(connectors, config)
        self.config: XEMMPerpTieredScannerConfig = config

        for connector_name in (config.maker_connector, config.taker_connector):
            connector = connectors.get(connector_name)
            if connector is not None:
                install_bybit_runtime_fixes(connector)

        self.executor_orchestrator._executor_mapping = {
            **self.executor_orchestrator._executor_mapping,
            "xemm_executor": PerpXEMMExecutor,
        }

        # --- Managers ---
        self._spread_engine = SpreadEngine(config, self.market_data_provider, self.logger())
        self._funding_carry = FundingCarryEngine(config, connectors)
        self._rest_scanner = RestScanner(config, connectors, self.logger(), self._spread_engine.symbol_map)
        self._hedge_manager = HedgeManager(
            config, connectors, self.market_data_provider,
            self._spread_engine, self.logger(),
        )
        from hummingbot.connector.markets_recorder import MarketsRecorder
        recorder = MarketsRecorder.get_instance()
        self._hedge_manager._accounting_recorder = recorder
        recorder.restore_market_states(recorder._config_file_path, self._hedge_manager)
        self._risk_manager = RiskManager(config, connectors, self.logger())
        self._position_auditor = PositionAuditor(connectors, self.logger())
        if any(is_lighter(cn) for cn in self.markets):
            self.market_data_provider.initialize_rate_sources([
                ConnectorPair(connector_name="binance", trading_pair="USDC-USDT"),
            ])

        # --- Internal state ---
        all_registered: Set[str] = set()
        for cn, pairs in self.markets.items():
            all_registered.update(scanner_pair(cn, pair) for pair in pairs)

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
        self._observed_execution_quality: Set[str] = set()
        self._bad_resting_venues: Dict[Tuple[str, str], float] = {}
        self._pair_quality_block_until: Dict[str, float] = {}
        self._oneway_reservations: Dict[str, str] = {}
        self._entry_reservations = {}
        self._entry_balance_task = None
        self._close_reconcile_task = None
        self._entry_block_log = {}
        self._pilot_started_at = None
        self._terminal_order_events = {}
        self._entry_account_checks = {}
        # Raw connector closes need independent listeners throughout shutdown.
        # The strategy base's own tracked-order lifecycle can finish earlier.
        self._close_event_forwarders = []
        for connector in connectors.values():
            for tag, callback in (
                (MarketEvent.OrderFilled, self.did_fill_order),
                (MarketEvent.OrderCancelled, self.did_cancel_order),
                (MarketEvent.OrderFailure, self.did_fail_order),
                (MarketEvent.BuyOrderCompleted, self.did_complete_buy_order),
                (MarketEvent.SellOrderCompleted, self.did_complete_sell_order),
            ):
                listener = EventForwarder(callback)
                connector.add_listener(tag, listener)
                self._close_event_forwarders.append((connector, tag, listener))
        self._runtime_version = (root_path() / "hummingbot" / "VERSION").read_text().strip()
        self.logger().info(f"[REVISION] XEMM v4 executable-profit-3; Hummingbot={self._runtime_version}; "
                           "account fees; applied-book freshness; pilot caps")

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
            from hummingbot.connector.derivative.bitget_perpetual import bitget_perpetual_constants as CONSTANTS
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
                replaced = self._spread_engine.ws_replacements.get(pair)
                if replaced is not None:
                    if self._pair_occupied(replaced):
                        continue
                    removed = []
                    for cn in (self.config.maker_connector, self.config.taker_connector):
                        books = self.connectors[cn].order_book_tracker.order_books
                        native_pair = venue_pair(cn, replaced)
                        removed.append(native_pair not in books or
                                       await self.market_data_provider.remove_order_book(cn, native_pair))
                    if not all(removed):
                        self.logger().error(f"[OB-SUB] Could not release {replaced}; promotion deferred")
                        self._pending_ob_subscriptions.add(pair)
                        continue
                    self._spread_engine.ws_universe.remove(replaced)
                    self._spread_engine.rest_universe.append(replaced)
                    self._ob_subscribed_pairs.discard(replaced)
                    self._spread_engine.ws_universe.append(pair)
                    self._spread_engine.ws_replacements.pop(pair)
                ok_maker = await self.market_data_provider.initialize_order_book(
                    self.config.maker_connector, venue_pair(self.config.maker_connector, pair)
                )
                ok_taker = await self.market_data_provider.initialize_order_book(
                    self.config.taker_connector, venue_pair(self.config.taker_connector, pair)
                )
                if ok_maker and ok_taker:
                    self._spread_engine.rest_promoted_pairs.add(pair)
                    if pair in self._spread_engine.rest_universe:
                        self._spread_engine.rest_universe.remove(pair)
                    self._ob_subscribed_pairs.add(pair)
                    self.logger().info(
                        f"[OB-SUB] {pair}: orderbook subscribed on both connectors"
                    )
                else:
                    self._pending_ob_subscriptions.add(pair)
                    self.logger().warning(
                        f"[OB-SUB] {pair}: subscription failed "
                        f"(maker={ok_maker}, taker={ok_taker})"
                    )
            except Exception as e:
                self._pending_ob_subscriptions.add(pair)
                self.logger().error(f"[OB-SUB] {pair}: {e}")

    # --------------------------------------------------- on_tick

    def on_tick(self):
        if self._is_stop_triggered:
            return
        self._tick_counter += 1
        self.update_executors_info()
        self._schedule_close_reconciliation()
        if not self.market_data_provider.ready:
            checks = getattr(self, "_entry_account_checks", {})
            for check in checks.values():
                check[2].cancel()
            checks.clear()
            # Fill-driven residual handling and reconciliation must survive a
            # public-data outage; normal entries/exits still require ready books.
            self._hedge_manager.register_completed_hedges(self.get_all_executors(), self.current_timestamp)
            self._hedge_manager._try_settle(self.current_timestamp, background=True)
            for eid, info in list(self._hedge_manager._all_hedges().items()):
                self._hedge_manager._balance_close(eid, info, self.current_timestamp)
            for oid, idx in list(self._hedge_manager.pending_close_orders.items()):
                self._hedge_manager._cancel_close(oid, idx)
            if self._tick_counter % 60 == 0:
                self.logger().warning(
                    "market_data_provider not ready -- skipping tick. "
                    f"Connectors: maker={self.config.maker_connector}, taker={self.config.taker_connector}"
                )
            return
        # Risk checks
        self._risk_manager.validate_perp_setup(
            self._tick_counter, self._setup_pairs, self.config.lazy_setup
        )
        self._position_auditor.audit_positions()

        executors = self.get_all_executors()
        now = self.current_timestamp
        if self._pilot_started_at is None:
            self._pilot_started_at = now
        self._refresh_entry_reservations(executors, now)
        self._update_execution_quality(executors, now)

        # Feed the lead-lag close gate (no-op unless close_leadlag_gate_enabled).
        self._hedge_manager.record_mids(now)
        self._hedge_manager.close_hedges_by_executable_pnl(
            executors, now, tick_shift=self.config.close_limit_tick_shift,
        )
        for group in self.executor_orchestrator.active_executors.values():
            for executor in group:
                if (isinstance(executor, PerpXEMMExecutor) and not executor.is_closed
                        and str(executor.config.id) in self._hedge_manager.entry_risk_exit_ids):
                    executor.request_risk_exit()
        self._hedge_manager.monitor_and_cancel_stale_close_orders(now)
        self._hedge_manager.monitor_hanging_hedges(executors, now)
        honest_pnl = (
            self._hedge_manager.realized_pnl_quote_total
            + self._hedge_manager.unrealized_pnl_quote()
        )
        if honest_pnl.is_finite():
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

    def _schedule_close_reconciliation(self):
        """Run private-order recovery even while public market data is unavailable."""
        if self._is_stop_triggered:
            return
        hm = self._hedge_manager
        hm._reconcile_close_orders(self.current_timestamp)
        if self._close_reconcile_task is not None:
            if not self._close_reconcile_task.done():
                return
            try:
                self._close_reconcile_task.result()
            except asyncio.CancelledError:
                pass
            except Exception:
                self.logger().exception("[CLOSE-RECONCILE] Background recovery failed; reservations retained")
            self._close_reconcile_task = None
        due = []
        for oid, idx in list(hm.close_order_index.items()):
            if idx["terminal"] and hm._order_reserved(oid, idx) == 0:
                continue
            missing = hm._tracked_order(idx, oid) is None and self.current_timestamp - idx["ts"] >= 3
            if missing:
                idx["status_uncertain"] = True
            if (idx.get("status_uncertain") or idx.get("failure_pending") or missing
                    or idx["terminal"] and hm._order_reserved(oid, idx) > 0):
                if time.monotonic() >= idx.get("next_status_reconcile_ts", 0):
                    due.append((oid, idx))
        if due:
            self._close_reconcile_task = asyncio.ensure_future(self._reconcile_uncertain_closes(due))

    async def _reconcile_uncertain_closes(self, orders):
        hm = self._hedge_manager
        for oid, idx in orders:
            if self._is_stop_triggered:
                return
            if hm.close_order_index.get(oid) is not idx:
                continue
            idx["next_status_reconcile_ts"] = time.monotonic() + 3
            await self._reconcile_native_order(idx["cn"], self._close_order_for_recovery(oid, idx))
        if not self._is_stop_triggered:
            hm._try_settle(self.current_timestamp, background=True)
            for eid, info in list(hm._all_hedges().items()):
                hm._balance_close(eid, info, self.current_timestamp)

    def _close_order_for_recovery(self, oid, idx):
        order = self._hedge_manager._tracked_order(idx, oid)
        if order is None:
            order = InFlightOrder(
                client_order_id=oid, trading_pair=venue_pair(idx["cn"], idx["pair"]),
                trade_type=TradeType[idx["side"]],
                order_type=OrderType.LIMIT_MAKER if idx["is_maker"] else OrderType.MARKET,
                amount=idx["amount"], price=idx["price"], creation_timestamp=idx["ts"],
                position=PositionAction.CLOSE)
            idx["tracked"] = order
        return order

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
                exchange_trade_id=getattr(event, "exchange_trade_id", None),
                timestamp=getattr(event, "timestamp", self.current_timestamp),
                trade_fee=getattr(event, "trade_fee", None),
            )
        except Exception as ex:
            self.logger().exception(f"[FILL-CAPTURE] {ex}")

    def did_complete_buy_order(self, event) -> None:
        self._terminal_order_events[event.order_id] = "FILLED"
        self._hedge_manager.record_close_complete(event.order_id, self.current_timestamp)

    def did_complete_sell_order(self, event) -> None:
        self._terminal_order_events[event.order_id] = "FILLED"
        self._hedge_manager.record_close_complete(event.order_id, self.current_timestamp)

    def did_fail_order(self, event) -> None:
        # Native OrderFailure also signals a transition to lost, not a confirmed rejection.
        try:
            self._hedge_manager.record_close_failure(
                getattr(event, "order_id", None), self.current_timestamp, event=event
            )
        except Exception as ex:
            self.logger().exception(f"[CLOSE-FAIL-CAPTURE] {ex}")

    def did_cancel_order(self, event) -> None:
        self._terminal_order_events[event.order_id] = "CANCELED"
        try:
            self._hedge_manager.record_close_cancel(
                getattr(event, "order_id", None), self.current_timestamp
            )
        except Exception as ex:
            self.logger().exception(f"[CLOSE-CANCEL-CAPTURE] {ex}")

    @staticmethod
    def _fill_fee_in_quote(event) -> Optional[Decimal]:
        """Actual fill fee, converted by the native fee model including rebates."""
        fee = getattr(event, "trade_fee", None)
        if fee is None:
            return None
        try:
            quote = event.trading_pair.split("-")[-1]
            return Decimal(str(fee.fee_amount_in_token(
                trading_pair=event.trading_pair, price=event.price,
                order_amount=event.amount, token=quote)))
        except Exception:
            return None

    # --------------------------------------------------- determine_executor_actions

    def determine_executor_actions(self) -> List[ExecutorAction]:
        executor_actions: List[ExecutorAction] = []
        attempted_pairs = set()
        checks = getattr(self, "_entry_account_checks", {})
        now = self.current_timestamp
        hm = self._hedge_manager
        if hm.entry_halt_reason:
            self._risk_manager.trading_halted = True
            self._risk_manager.halt_reason = hm.entry_halt_reason
        if self.config.max_completed_cycles and hm.realized_hedge_count >= self.config.max_completed_cycles:
            self._risk_manager.trading_halted = True
            self._risk_manager.halt_reason = "pilot_cycle_limit"
        if (self.config.pilot_duration_sec and self._pilot_started_at is not None
                and now - self._pilot_started_at >= self.config.pilot_duration_sec):
            self._risk_manager.trading_halted = True
            self._risk_manager.halt_reason = "pilot_time_limit"
        if self._risk_manager.trading_halted or not self.config.entries_enabled:
            for check in checks.values():
                check[2].cancel()
            checks.clear()
            return [StopExecutorAction(executor_id=e.id, keep_position=True)
                    for e in self.get_all_executors() if not e.is_done
                    and getattr(getattr(e, "status", None), "name", "") == "RUNNING"]
        if getattr(hm, "accounting_blocks_entry", False) is True:
            for check in checks.values():
                check[2].cancel()
            checks.clear()
            return []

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
                ignored_pairs |= {p for p, until in hm.pair_reentry_after.items() if now < until}
                occupied = {p for p in self._active_pairs if self._pair_occupied(p)}

                for pair, *_ in self._spread_engine.spread_ranking:
                    if pair in self._spread_engine.ws_universe and pair not in ignored_pairs:
                        self._log_unavailable_account_fees(pair, now)

                to_add, to_switch_out, rest_needing_ob = self._spread_engine.get_top_pairs(
                    self._active_pairs,
                    self._switching_pairs,
                    self._pair_activated_ts,
                    ignored_pairs,
                    now,
                    occupied_pairs=occupied,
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
                if not self._get_active_executors_for_pair(pair) and not self._hedge_manager.has_pair(pair):
                    finished_switching.add(pair)
                    self._active_pairs.discard(pair)
                    self._pair_force_close_sent.discard(pair)
            self._switching_pairs -= finished_switching

        imbalance_cap = self._spread_engine.imbalance_cap()

        for pair in list(self._active_pairs):
            if now < hm.pair_reentry_after.get(pair, 0):
                continue
            if self._pair_quality_block_until.get(pair, 0) > now:
                continue
            spread_data = self._spread_engine.calculate_spread(pair)
            has_ws_data = spread_data is not None
            if spread_data is None:
                continue
            best_spread, buy_spread, sell_spread, mid_price = spread_data

            min_eligible = self._spread_engine.min_eligible_raw_spread(pair)
            self._log_unavailable_account_fees(pair, now)
            if best_spread < min_eligible * Decimal("0.5"):
                executor_actions.extend(self._stop_idle_executors(pair))
                if not self._pair_occupied(pair):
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
            if not self.config.entries_enabled:
                continue
            if not self._spread_engine.books_fresh(pair):
                self._log_entry_block(pair, "STALE_BOOK", now)
                executor_actions.extend(self._stop_idle_executors(pair))
                continue
            if any(not state["balance_confirmed"] for state in self._entry_reservations.values()):
                continue
            if self._pair_occupied(pair):
                continue
            if not self._risk_manager.position_modes_ready() or self._hedge_manager.blocks_pair(pair):
                continue
            if self.config.position_mode == PositionMode.ONEWAY and self._oneway_pair_busy(pair):
                continue
            if pair in self._hedge_manager.quarantined_pairs:
                continue
            if not has_ws_data:
                continue

            notional_imbalance = self._notional_imbalance(pair)
            candidates = []
            for economic_side, direction, levels, active in (
                (TradeType.BUY, "BUY_PRIMARY", self._spread_engine.parsed_buy_levels,
                 self._get_active_buy_executors_by_level(pair)),
                (TradeType.SELL, "SELL_PRIMARY", self._spread_engine.parsed_sell_levels,
                 self._get_active_sell_executors_by_level(pair)),
            ):
                layout = self._select_entry_layout(pair, direction, now)
                if layout is None:
                    continue
                cost = self._spread_engine.cost_pct(pair, economic_side,
                                                    layout["maker_connector"], layout["taker_connector"])
                for target_profit, weight in levels:
                    if active.get(target_profit):
                        continue
                    if (economic_side == TradeType.BUY and notional_imbalance >= imbalance_cap
                            or economic_side == TradeType.SELL and notional_imbalance <= -imbalance_cap):
                        break
                    goal_pct = max(target_profit, self.config.min_close_profit_pct,
                                   self.config.min_close_profit_quote / self.config.cycle_notional_cap_quote)
                    if layout["spread"] < goal_pct + cost:
                        self._log_entry_block(pair, "FULL_CYCLE_COST_OR_FEES", now)
                        continue
                    amount = self._spread_engine.level_notional(economic_side, weight) / layout["mid_price"]
                    amount = self._affordable_entry_amount(pair, layout, amount)
                    if amount <= 0:
                        self._log_entry_block(pair, "BUDGET_OR_MINIMUM", now)
                        continue
                    if layout["spread"] < cost + max(goal_pct, self.config.min_close_profit_quote / (amount * layout["mid_price"])):
                        continue
                    if self._spread_engine.taker_depth_ok(
                            pair, layout["maker_side"], amount, layout["taker_connector"]):
                        projection = self._entry_cycle_projection(pair, layout, amount, target_profit)
                        if projection is not None and projection["net"] >= projection["goal"]:
                            candidates.append(((projection["net"] - projection["goal"]) / projection["basis"],
                                               economic_side, layout, target_profit, weight, amount, projection))
            # One cycle per pair in either exchange position mode.
            candidates = sorted(candidates, key=lambda item: item[0], reverse=True)[:1]
            for _, economic_side, layout, target_profit, weight, amount, projection in candidates:
                attempted_pairs.add(pair)
                attempt = (economic_side.name, layout["maker_connector"], layout["taker_connector"],
                           layout["maker_side"].name, target_profit, weight, amount)
                if not self._pair_leverage_ready(pair, attempt=attempt):
                    self._log_entry_block(pair, "ACCOUNT_CHECK_PENDING_OR_BLOCKED", now)
                    continue
                action = self._build_executor_action(
                    pair, layout["mid_price"], layout["maker_side"], target_profit, weight, amount,
                    maker_connector=layout["maker_connector"], taker_connector=layout["taker_connector"],
                    economic_side=economic_side)
                executor_actions.append(action)
                if hasattr(self, "_entry_account_checks"):
                    self._entry_account_checks.pop(pair, None)
                self.logger().info(f"[ENTRY-QUOTE] {pair} eid={action.executor_config.id} "
                                   f"maker={layout['maker_connector']} side={layout['maker_side'].name} "
                                   f"amount={amount} zero_exit_basis_forecast={projection}")
                self._entry_reservations[str(action.executor_config.id)] = dict(
                    pair=pair, notional=amount * layout["mid_price"], balance_confirmed=False)
                if self.config.position_mode == PositionMode.ONEWAY:
                    self._oneway_reservations[pair] = str(action.executor_config.id)

        for pair in set(checks) - attempted_pairs:
            checks.pop(pair)[2].cancel()
        return executor_actions

    def _log_unavailable_account_fees(self, pair, now):
        if self.config.require_account_fees:
            rates = [self._spread_engine.fee_rates(cn, pair)
                     for cn in (self.config.maker_connector, self.config.taker_connector)]
            if any(rate is None for rate in rates):
                self._log_entry_block(pair, "ACCOUNT_FEES_UNAVAILABLE", now)

    def _log_entry_block(self, pair, reason, now):
        key = (pair, reason)
        if now - self._entry_block_log.get(key, -float("inf")) >= 60:
            self._entry_block_log[key] = now
            details = ""
            if reason == "STALE_BOOK":
                details = " " + self._spread_engine.book_diagnostics(pair)
            elif reason in ("FULL_CYCLE_COST_OR_FEES", "ACCOUNT_FEES_UNAVAILABLE"):
                fee_details = []
                for cn in (self.config.maker_connector, self.config.taker_connector):
                    connector = self.connectors.get(cn)
                    accessor = getattr(connector, "account_fee_rates", None)
                    native_pair = venue_pair(cn, pair)
                    cached = accessor(native_pair) if accessor else None
                    if cached is None:
                        status = "not loaded or unsupported"
                    elif cached[2] > self.config.max_fee_age_sec:
                        status = f"expired age={cached[2]:.1f}s"
                    else:
                        status = f"loaded age={cached[2]:.1f}s"
                    diagnostic = getattr(connector, "account_fee_diagnostics", None)
                    if diagnostic:
                        status += " " + diagnostic(native_pair)
                    fee_details.append(f"{cn}[{status}]")
                details = " " + " ".join(fee_details)
            elif reason == "LEVERAGE_PENDING":
                details = f" expected={self.config.leverage}x actual=" + ",".join(
                    f"{cn}:{self.connectors[cn].get_leverage(venue_pair(cn, pair))}x"
                    for cn in (self.config.maker_connector, self.config.taker_connector))
            self.logger().info(f"[ENTRY-BLOCK] {pair} {reason}{details}")

    def _entry_cycle_projection(self, pair, layout, amount, target_profit):
        """Full-cycle forecast assuming zero exit basis; convergence is not assured."""
        try:
            is_long = layout["maker_side"] == TradeType.BUY
            maker_cn, taker_cn = layout["maker_connector"], layout["taker_connector"]
            maker_px = Decimal(str(self.market_data_provider.get_price_by_type(
                maker_cn, venue_pair(maker_cn, pair), PriceType.BestBid if is_long else PriceType.BestAsk)))
            maker_px *= quote_to_usdt(maker_cn, pair)
            depth = self.market_data_provider.get_order_book(
                taker_cn, venue_pair(taker_cn, pair)).get_vwap_for_volume(not is_long, float(amount))
            taker_px = Decimal(str(depth.result_price)) * quote_to_usdt(taker_cn, pair)
            if (not maker_px.is_finite() or maker_px <= 0 or not taker_px.is_finite() or taker_px <= 0
                    or Decimal(str(depth.result_volume)) < amount):
                return None
            maker_rates = self._spread_engine.fee_rates(layout["maker_connector"], pair)
            taker_rates = self._spread_engine.fee_rates(layout["taker_connector"], pair)
            if maker_rates is None or taker_rates is None:
                return None
            common = (maker_px + taker_px) / 2
            result = round_trip_projection(
                amount=amount, maker_entry=maker_px, taker_entry=taker_px,
                maker_exit=common, taker_exit=common, maker_is_long=is_long,
                entry_fee=amount * (maker_px * maker_rates[0] + taker_px * (
                    taker_rates[1] + self.config.slippage_buffer_pct)),
                maker_exit_cost_rate=maker_rates[1] + self.config.slippage_buffer_pct,
                taker_exit_cost_rate=taker_rates[1] + self.config.slippage_buffer_pct)
            result.update(basis=amount * maker_px,
                          entry_fee_forecast=amount * (maker_px * maker_rates[0] + taker_px * taker_rates[1]),
                          exit_fee_forecast=amount * common * (maker_rates[1] + taker_rates[1]),
                          slippage_reserve=amount * self.config.slippage_buffer_pct * (taker_px + 2 * common),
                          goal=max(self.config.min_close_profit_quote,
                                   max(target_profit, self.config.min_close_profit_pct) * amount * maker_px))
            return result
        except Exception:
            self.logger().exception(f"[ENTRY-QUOTE] {pair} full-cycle forecast unavailable")
            return None

    def _pair_occupied(self, pair):
        return (self._hedge_manager.has_pair(pair) or bool(self._get_active_executors_for_pair(pair))
                or any(state["pair"] == pair for state in self._entry_reservations.values())
                or any(self._hedge_manager._get_pos_size(cn, pair) != 0
                       for cn in (self.config.maker_connector, self.config.taker_connector))
                or any(scanner_pair(cn, order.trading_pair) == pair for cn, connector in self.connectors.items()
                       for order in connector.in_flight_orders.values()))

    def _pair_leverage_ready(self, pair, attempt=None):
        supported = [(cn, connector) for cn, connector in self.connectors.items()
                     if callable(getattr(type(connector), "entry_account_clear", None))]
        if not supported:
            return all(connector.get_leverage(venue_pair(cn, pair)) == self.config.leverage
                       for cn, connector in self.connectors.items())
        if any(connector.get_leverage(venue_pair(cn, pair)) != self.config.leverage
               for cn, connector in self.connectors.items() if (cn, connector) not in supported):
            return False
        sessions = tuple(connector.private_connection_id for _, connector in supported)
        if any(session is None or not connector.ready
               for session, (_, connector) in zip(sessions, supported)):
            check = self._entry_account_checks.pop(pair, None)
            if check is not None:
                check[2].cancel()
            return False
        now = time.monotonic()
        # Consume this candidate's confirmation on the next scheduled tick.
        # Every maker OPEN still takes its own fresh asynchronous account snapshot.
        confirmation_ttl = max(1.0, getattr(getattr(self, "clock", None), "tick_size", 1.0))
        check = self._entry_account_checks.get(pair)
        if check is not None:
            previous_sessions, started, task, *previous_attempt = check
            if sessions != previous_sessions or previous_attempt != [attempt]:
                task.cancel()
                self._entry_account_checks.pop(pair, None)
            elif not task.done():
                return False
            else:
                self._entry_account_checks.pop(pair, None)
                if not task.cancelled() and now - getattr(task, "confirmed_at", started) <= confirmation_ttl:
                    return bool(task.result())
        self._entry_account_checks[pair] = (
            sessions, now, asyncio.create_task(self._check_entry_accounts(pair, supported)), attempt
        )
        return False

    async def _check_entry_accounts(self, pair, connectors, expected_amounts=None):
        try:
            sessions = tuple(connector.private_connection_id for _, connector in connectors)
            if any(session is None or not connector.ready
                   for session, (_, connector) in zip(sessions, connectors)):
                return False

            async def check(cn, connector):
                native_pair = venue_pair(cn, pair)
                kwargs = {} if expected_amounts is None else {"expected_amount": expected_amounts[cn]}
                if not await connector.entry_account_clear(
                    native_pair, self.config.position_mode, self.config.margin_mode.upper(), self.config.leverage, **kwargs
                ):
                    return False
                if not connector.is_leverage_confirmed(native_pair, self.config.leverage):
                    await connector._execute_set_leverage(native_pair, self.config.leverage)
                    return False  # Take a new private snapshot after the setting change.
                return True

            valid = all(await asyncio.wait_for(
                asyncio.gather(*(check(cn, connector) for cn, connector in connectors)), timeout=25
            ))
            valid = valid and sessions == tuple(connector.private_connection_id for _, connector in connectors)
            if valid:
                asyncio.current_task().confirmed_at = time.monotonic()
            return valid
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger().warning(f"[ENTRY-ACCOUNT] {pair} reconciliation failed", exc_info=True)
            return False

    def _affordable_entry_amount(self, pair, layout, amount):
        # Pending submissions reserve BOTH venues. Serialize balance acknowledgements
        # so native available balances and local collateral are never debited twice.
        budget = self._spread_engine.total_notional_budget() / 2
        used = sum((state["notional"] for state in self._entry_reservations.values()), Decimal("0"))
        amount = min(amount, max(Decimal("0"), budget - used) / layout["mid_price"],
                     self.config.cycle_notional_cap_quote / layout["mid_price"])
        candidates = []
        for leg, side in (("maker", layout["maker_side"]),
                          ("taker", TradeType.SELL if layout["maker_side"] == TradeType.BUY else TradeType.BUY)):
            cn = layout[leg + "_connector"]
            connector = self.connectors[cn]
            native_pair = venue_pair(cn, pair)
            price = Decimal(str(self.market_data_provider.get_price_by_type(
                cn, native_pair, PriceType.BestAsk if side == TradeType.BUY else PriceType.BestBid)))
            amount = min(amount, self.config.cycle_notional_cap_quote / (price * quote_to_usdt(cn, pair)))
            candidate = PerpetualOrderCandidate(
                trading_pair=native_pair, is_maker=leg == "maker",
                order_type=OrderType.LIMIT_MAKER if leg == "maker" else OrderType.MARKET,
                order_side=side, amount=amount, price=price, leverage=Decimal(self.config.leverage),
                position_close=False)
            adjusted = connector.budget_checker.adjust_candidates([candidate], all_or_none=False)[0]
            amount = min(amount, adjusted.amount)
            candidates.append((connector, candidate))
        # A common amount must satisfy both lot grids, never round exposure up.
        increments = [Decimal(str(connector.trading_rules[candidate.trading_pair].min_base_amount_increment))
                      for connector, candidate in candidates]
        amount = common_base_amount(amount, increments)
        for connector, candidate in candidates:
            rule = connector.trading_rules[candidate.trading_pair]
            if amount < rule.min_order_size or amount * candidate.price < rule.min_notional_size:
                return Decimal("0")
            candidate.amount = amount
            if connector.budget_checker.adjust_candidates([candidate], all_or_none=True)[0].amount != amount:
                return Decimal("0")
        return amount

    def _refresh_entry_reservations(self, executors, now):
        known = {str(e.id): e for e in executors}
        for eid, state in list(self._entry_reservations.items()):
            executor = known.get(eid)
            if executor is not None and executor.is_done:
                if (getattr(executor.close_type, "name", "") in ("FAILED", "INSUFFICIENT_BALANCE")
                        and not state.get("failure_noted")):
                    self._pair_quality_block_until[state["pair"]] = now + self.config.pair_rotation_cooldown_sec
                    state["failure_noted"] = True
                if not state["balance_confirmed"] and (self._entry_balance_task is None or self._entry_balance_task.done()):
                    self._entry_balance_task = asyncio.ensure_future(self._confirm_entry_balances(eid))
                    break
                if state["balance_confirmed"] and (eid in self._hedge_manager.closed_executor_ids
                                                   or not self._hedge_manager.executor_has_filled(executor)
                                                   and all(self._hedge_manager._get_pos_size(cn, state["pair"]) == 0
                                                           for cn in (self.config.maker_connector, self.config.taker_connector))):
                    self._entry_reservations.pop(eid)

    async def _confirm_entry_balances(self, eid):
        try:
            for connector in self.connectors.values():
                await connector._update_balances()
                await connector._update_positions()
            if eid in self._entry_reservations:
                self._entry_reservations[eid]["balance_confirmed"] = True
        except Exception:
            self.logger().exception("[ENTRY-BALANCE] Reservation retained until native balance refresh succeeds")
            await asyncio.sleep(5)

    # --------------------------------------------------- executor helpers

    def _oneway_pair_busy(self, pair: str) -> bool:
        hm = self._hedge_manager
        executors = self._get_executors_for_pair(pair)
        if hm.has_pair(pair):
            return True
        if any(hm._get_pos_size(cn, pair) != 0 for cn in (self.config.maker_connector, self.config.taker_connector)):
            return True
        if any(scanner_pair(cn, order.trading_pair) == pair for cn, connector in self.connectors.items()
               for order in getattr(connector, "in_flight_orders", {}).values()):
            return True
        if any(not e.is_done or (hm.executor_has_filled(e) and str(e.id) not in hm.closed_executor_ids)
               for e in executors):
            return True
        reserved = self._oneway_reservations.get(pair)
        if reserved is not None:
            known = next((e for e in executors if str(e.id) == reserved), None)
            if reserved not in hm.closed_executor_ids and (known is None or not known.is_done):
                return True
            self._oneway_reservations.pop(pair, None)
        return False

    def _select_entry_layout(self, pair: str, direction: str, now: float) -> Optional[Dict]:
        layouts = self._spread_engine.calculate_entry_layouts(pair).get(direction, [])
        if not layouts:
            return None
        if not self.config.dynamic_resting_venue:
            layouts = [
                layout for layout in layouts
                if layout["maker_connector"] == self.config.maker_connector
            ]
        viable = [
            layout for layout in layouts
            if self._bad_resting_venues.get((pair, layout["maker_connector"]), 0) <= now
        ]
        if self.config.funding_carry_enabled:
            minimum_carry = Decimal(str(self.config.min_funding_entry_carry_bps))
            viable = [
                layout for layout in viable
                if self._funding_carry.layout_carry_bps(
                    pair,
                    layout["maker_connector"],
                    layout["taker_connector"],
                    layout["maker_side"],
                ) >= minimum_carry
            ]
        if not viable:
            return None
        return max(viable, key=lambda layout: layout["spread"] - self._spread_engine.cost_pct(
            pair, maker_connector=layout["maker_connector"], taker_connector=layout["taker_connector"]))

    def _update_execution_quality(self, executors, now: float) -> None:
        expired = [key for key, until in self._bad_resting_venues.items() if until <= now]
        for key in expired:
            self._bad_resting_venues.pop(key, None)
        for pair, until in list(self._pair_quality_block_until.items()):
            if until <= now:
                self._pair_quality_block_until.pop(pair, None)

        threshold = Decimal(str(self.config.poor_fill_edge_pct))
        cooldown = float(self.config.resting_venue_cooldown_sec)
        for executor in executors:
            executor_id = str(executor.id)
            if executor_id in self._observed_execution_quality or not executor.is_done:
                continue
            self._observed_execution_quality.add(executor_id)
            info = executor.custom_info or {}
            hedged_amount = Decimal(str(info.get("hedged_amount_base", "0") or "0"))
            if hedged_amount <= 0:
                continue
            edge = Decimal(str(info.get("realized_entry_net_pct", "0") or "0"))
            if not edge.is_finite():
                continue
            if edge >= threshold:
                continue
            pair = str(info.get("maker_trading_pair", ""))
            maker_connector = str(info.get("maker_connector", ""))
            if not pair or not maker_connector:
                continue
            pair = scanner_pair(maker_connector, pair)
            self._bad_resting_venues[(pair, maker_connector)] = now + cooldown
            other = (
                self.config.taker_connector
                if maker_connector == self.config.maker_connector
                else self.config.maker_connector
            )
            if self._bad_resting_venues.get((pair, other), 0) > now:
                self._pair_quality_block_until[pair] = now + cooldown
                self.logger().warning(
                    f"[FILL-GUARD] {pair}: both resting venues produced poor entry "
                    f"quality; blocking new entries for {cooldown:.0f}s."
                )
            else:
                self.logger().warning(
                    f"[FILL-GUARD] {pair}: {maker_connector} realized entry edge "
                    f"{edge * 10000:.2f} bps < {threshold * 10000:.2f}; "
                    f"flipping the resting venue for {cooldown:.0f}s."
                )

    def _get_executors_for_pair(self, trading_pair: str):
        return self.filter_executors(
            executors=self.get_all_executors(),
            filter_func=lambda e: e.config.buying_market.trading_pair == venue_pair(
                e.config.buying_market.connector_name, trading_pair)
            or e.config.selling_market.trading_pair == venue_pair(e.config.selling_market.connector_name, trading_pair),
        )

    def _get_active_executors_for_pair(self, trading_pair: str):
        return [e for e in self._get_executors_for_pair(trading_pair) if not e.is_done]

    def _get_active_buy_executors_by_level(self, trading_pair: str) -> Dict[Decimal, list]:
        result: Dict[Decimal, list] = {}
        actives = [
            e for e in self._get_active_executors_for_pair(trading_pair)
            if e.config.buying_market.connector_name == self.config.maker_connector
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
            if e.config.buying_market.connector_name != self.config.maker_connector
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
            if e.config.buying_market.connector_name == self.config.maker_connector:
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
        maker_connector: Optional[str] = None,
        taker_connector: Optional[str] = None,
        economic_side: Optional[TradeType] = None,
    ) -> CreateExecutorAction:
        min_profit = max(target_profit - PROFIT_BOUND_LOWER_BPS, Decimal("0"))
        max_profit = target_profit + PROFIT_BOUND_UPPER_BPS
        if order_amount_base is None:
            level_notional = self._spread_engine.level_notional(
                economic_side or maker_side, amount_quote
            )
            order_amount_base = level_notional / mid_price

        maker_connector = maker_connector or self.config.maker_connector
        taker_connector = taker_connector or self.config.taker_connector

        maker = ConnectorPair(connector_name=maker_connector, trading_pair=venue_pair(maker_connector, pair))
        taker = ConnectorPair(connector_name=taker_connector, trading_pair=venue_pair(taker_connector, pair))
        buying, selling = (maker, taker) if maker_side == TradeType.BUY else (taker, maker)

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
        self._is_stop_triggered = True
        self._hedge_manager.stopping = True
        active_markets = set(self.active_markets)
        missing_markets = [connector for connector in self.connectors.values() if connector not in active_markets]
        if missing_markets:
            self.add_markets(missing_markets)
        for task in (self._ob_subscribe_task, self._close_reconcile_task,
                     *(check[2] for check in self._entry_account_checks.values())):
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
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
        if self._entry_balance_task is not None and not self._entry_balance_task.done():
            self._entry_balance_task.cancel()
            await asyncio.gather(self._entry_balance_task, return_exceptions=True)

        if self.config.flatten_on_stop:
            try:
                await self._flatten_all_positions()
            except Exception as ex:
                self.logger().exception(f"[STOP_INCOMPLETE] Unexpected error: {ex}")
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
        self._risk_manager.stop()
        for connector, tag, listener in self._close_event_forwarders:
            connector.remove_listener(tag, listener)

    # --------------------------------------------------- shutdown flatten

    async def _flatten_all_positions(self) -> None:
        """Drain existing orders first; close each confirmed residual only once."""
        hm = self._hedge_manager
        started = time.monotonic()
        tick_origin = self.current_timestamp

        def now():
            return tick_origin + time.monotonic() - started

        account_wide = hm.config.flatten_external_positions_on_stop
        managed_ids = set(hm.close_order_index)
        for executors in self.executor_orchestrator.active_executors.values():
            for executor in executors:
                if isinstance(executor, PerpXEMMExecutor) and str(executor.config.id) not in hm.closed_executor_ids:
                    managed_ids.update(executor._maker_orders)
                    managed_ids.update(executor._hedge_orders)
        waiting = {}
        last_reconcile = {}
        for oid, idx in hm.close_order_index.items():
            if not idx["terminal"] or hm._order_reserved(oid, idx) > 0:
                waiting[(idx["cn"], oid)] = self._close_order_for_recovery(oid, idx)
        for cn, connector in self.connectors.items():
            for oid, order in list(getattr(connector, "in_flight_orders", {}).items()):
                if not account_wide and oid not in managed_ids:
                    continue
                waiting[(cn, oid)] = order
                if oid in hm.close_order_index:
                    hm.close_order_index[oid]["tracked"] = order
                if order.order_type.is_limit_type():
                    connector.cancel(order.trading_pair, oid)
        # Connector order creation is asynchronous. Include child IDs which have
        # been returned to an executor but are not in in_flight_orders yet.
        for executors in self.executor_orchestrator.active_executors.values():
            for executor in executors:
                if isinstance(executor, PerpXEMMExecutor) and not executor.is_closed:
                    for cn, orders in ((executor.maker_connector, executor._maker_orders),
                                       (executor.taker_connector, executor._hedge_orders)):
                        for oid, child in orders.items():
                            if oid not in executor._completed_order_ids and not child.is_done:
                                waiting.setdefault((cn, oid), None)
        deadline = time.monotonic() + FLATTEN_ROUND_TIMEOUT_S
        while waiting:
            for (cn, oid), original in list(waiting.items()):
                connector = self.connectors[cn]
                tracker = getattr(connector, "_order_tracker", None)
                tracked = (tracker.all_fillable_orders.get(oid) if tracker is not None else None) or original
                lost = tracker is not None and oid in tracker.lost_orders
                event = self._terminal_order_events.get(oid)
                close_idx = hm.close_order_index.get(oid, {})
                uncertain = close_idx.get("status_uncertain") and not close_idx.get("rest_terminal_confirmed")
                if not lost and not uncertain and (event in ("CANCELED", "FAILED", "FILLED")
                        or tracked is not None and tracked.is_done and not getattr(tracked, "is_failure", False)):
                    waiting.pop((cn, oid))
                elif tracked is not None and tracked.order_type.is_limit_type():
                    connector.cancel(tracked.trading_pair, oid)
                if (cn, oid) in waiting and tracked is not None and time.monotonic() - last_reconcile.get((cn, oid), 0) >= 3:
                    last_reconcile[(cn, oid)] = time.monotonic()
                    if await self._reconcile_native_order(cn, tracked):
                        waiting.pop((cn, oid), None)
            hm._reconcile_close_orders(now())
            if waiting:
                if time.monotonic() >= deadline:
                    self.logger().error("[STOP_INCOMPLETE] Existing order status is unresolved; no duplicate closes sent. "
                                        f"Unresolved IDs: {list(waiting)}")
                    return
                await asyncio.sleep(FLATTEN_POLL_INTERVAL_S)
        # A terminal event and the position cache can arrive in either order.
        # Refresh through the native connector before taking the shutdown target.
        for connector in self.connectors.values():
            await connector._update_positions()
        # Recover entry children as well, including already cached terminal orders.
        for executors in self.executor_orchestrator.active_executors.values():
            for executor in executors:
                if not isinstance(executor, PerpXEMMExecutor):
                    continue
                if str(executor.config.id) in hm.closed_executor_ids:
                    continue
                if (executor.is_closed and str(executor.config.id) not in self._entry_reservations
                        and str(executor.config.id) not in hm._all_hedges()):
                    continue
                for cn, orders in ((executor.maker_connector, executor._maker_orders),
                                   (executor.taker_connector, executor._hedge_orders)):
                    for oid, child in orders.items():
                        if executor.is_confirmed_zero_fill_rejection(oid):
                            continue
                        tracked = self.connectors[cn]._order_tracker.all_fillable_orders.get(oid) or child.order
                        if tracked is None or not await self._reconcile_native_order(cn, tracked):
                            self.logger().error(f"[STOP_INCOMPLETE] Entry child {oid} is unresolved")
                            return
                        executor._resolve_uncertain_order(oid)
                await executor.control_shutdown_process()
        # A cancellation can overtake a fill notification. Recover its fills
        # before comparing managed quantities to the refreshed positions.
        for oid, idx in list(hm.close_order_index.items()):
            tracked = hm._tracked_order(idx, oid)
            if tracked is not None and idx["terminal"] and not idx.get("rest_terminal_confirmed"):
                deadline = time.monotonic() + FLATTEN_ROUND_TIMEOUT_S
                while not await self._reconcile_native_order(idx["cn"], tracked):
                    if time.monotonic() >= deadline:
                        self.logger().error(f"[STOP_INCOMPLETE] Close {oid} fills remain unresolved")
                        return
                    await asyncio.sleep(FLATTEN_POLL_INTERVAL_S)
        self.update_executors_info()
        hm.register_completed_hedges(self.get_all_executors(), now())
        hm._try_settle(now(), background=True)
        managed = {}
        for eid, info in hm._all_hedges().items():
            maker_side, taker_side, _, _ = hm._position_layout(info)
            for leg, side in (("maker", maker_side), ("taker", taker_side)):
                cn = info[leg + "_cn"]
                key = (cn, venue_pair(cn, info["pair"]), side)
                managed[key] = managed.get(key, Decimal("0")) + hm._remaining_leg_size(eid, info, leg)
        external = {}
        actual = {}
        for cn, pair, amount, entry in self._collect_open_positions():
            key = (cn, pair, "LONG" if amount > 0 else "SHORT")
            actual[key] = abs(amount)
            leftover = abs(amount) - managed.get(key, Decimal("0"))
            if account_wide and leftover > 0:
                external[key] = dict(target=leftover, entry=entry, orders={})
        if any(actual.get(key, Decimal("0")) < amount for key, amount in managed.items()):
            self.logger().error("[STOP_INCOMPLETE] Native positions disagree with captured fills; reconcile manually. "
                                "No duplicate closes sent.")
            return
        last_position_refresh = time.monotonic()
        for round_num in range(FLATTEN_MAX_ROUNDS):
            deadline = time.monotonic() + FLATTEN_ROUND_TIMEOUT_S
            while time.monotonic() < deadline:
                if time.monotonic() - last_position_refresh >= 3:
                    for connector in self.connectors.values():
                        await asyncio.wait_for(connector._update_positions(), timeout=3)
                    last_position_refresh = time.monotonic()
                for oid, idx in list(hm.close_order_index.items()):
                    if not idx["terminal"] and now() - idx["ts"] >= 3:
                        tracked = hm._tracked_order(idx, oid)
                        if tracked is not None and time.monotonic() - last_reconcile.get((idx["cn"], oid), 0) >= 3:
                            last_reconcile[(idx["cn"], oid)] = time.monotonic()
                            await self._reconcile_native_order(idx["cn"], tracked)
                hm.force_close_all(now())
                external_done = True
                for (cn, pair, side), state in external.items():
                    connector = self.connectors[cn]
                    tracker = connector._order_tracker
                    filled, pending = Decimal("0"), False
                    for oid, original in list(state["orders"].items()):
                        tracked = tracker.all_fillable_orders.get(oid) or original
                        if tracked is None:
                            pending = True
                            continue
                        state["orders"][oid] = tracked
                        terminal = (self._terminal_order_events.get(oid) in ("CANCELED", "FILLED", "FAILED")
                                    or tracked.is_done and not tracked.is_failure and oid not in tracker.lost_orders)
                        if not terminal and time.monotonic() - last_reconcile.get((cn, oid), 0) >= 3:
                            last_reconcile[(cn, oid)] = time.monotonic()
                            terminal = await self._reconcile_native_order(cn, tracked)
                        filled += tracked.executed_amount_base
                        pending |= not terminal
                    remaining = max(Decimal("0"), state["target"] - filled)
                    if remaining > 0 and not pending:
                        amount = remaining if side == "LONG" else -remaining
                        oid = self._send_market_close(cn, pair, amount, state["entry"])
                        if oid:
                            state["orders"][oid] = tracker.all_fillable_orders.get(oid)
                            pending = True
                    external_done &= remaining == 0 and not pending
                managed_closed = all(
                    not hm._live_orders(eid) and all(
                        hm._remaining_leg_size(eid, info, leg) == 0 for leg in ("maker", "taker"))
                    for eid, info in hm._all_hedges().items()
                )
                if external_done and managed_closed:
                    for connector in self.connectors.values():
                        await connector._update_positions()
                    if not account_wide or not self._collect_open_positions():
                        try:
                            await hm.save_accounting_on_stop()
                        except Exception:
                            self.logger().exception("[STOP_INCOMPLETE] Ledger write failed; accounting still pending.")
                            await asyncio.sleep(FLATTEN_POLL_INTERVAL_S)
                            continue
                        if hm.has_unrecoverable_close_fees:
                            self.logger().error("[STOP_INCOMPLETE] Actual close fee details still require reconciliation.")
                            await asyncio.sleep(FLATTEN_POLL_INTERVAL_S)
                            continue
                        if hm._all_hedges():
                            self.logger().warning("[STOP-ACCOUNTING-PENDING] Quantities closed; native fills saved "
                                                  "in the strategy database for valuation after FX recovery.")
                        else:
                            self.logger().info("[STOP-FLATTEN] Quantities closed and financial accounting completed.")
                        return
                await asyncio.sleep(FLATTEN_POLL_INTERVAL_S)
            self.logger().warning(f"[STOP-FLATTEN] Round {round_num + 1}: awaiting confirmed residuals")
        self.logger().error(f"[STOP_INCOMPLETE] Unresolved residuals: {self._position_auditor.snapshot_positions()}")

    async def _reconcile_native_order(self, cn, order):
        """Recover identity first, then deliver missed fills through the native tracker."""
        connector = self.connectors[cn]
        temporary_listeners = []
        try:
            orchestrator = getattr(self, "executor_orchestrator", None)
            for executors in getattr(orchestrator, "active_executors", {}).values():
                for executor in executors:
                    if (isinstance(executor, PerpXEMMExecutor) and executor.is_closed
                            and (order.client_order_id in executor._maker_orders
                                 or order.client_order_id in executor._hedge_orders)):
                        executor.register_events()
                        temporary_listeners.append(executor)
            update = await asyncio.wait_for(connector._request_order_status(tracked_order=order), timeout=3)
            if (update.client_order_id != order.client_order_id or update.exchange_order_id is None
                    or str(update.exchange_order_id).upper() in ("", "UNKNOWN")):
                # Native time-synchronizer error handling can return the current
                # local state without an exchange response. It cannot prove finality.
                raise ValueError("No authoritative exchange order identity in status response")
            order.update_exchange_order_id(str(update.exchange_order_id))
            fills = await asyncio.wait_for(connector._all_trade_updates_for_order(order=order), timeout=3)
            tracker = connector._order_tracker
            oid = order.client_order_id
            was_lost = oid in tracker.lost_orders
            terminal = update.new_state.name in ("CANCELED", "FILLED", "FAILED")
            if not was_lost and (oid not in tracker.all_fillable_orders or not terminal):
                # The saved native object may have outlived the terminal-order cache.
                tracker.start_tracking_order(order)
            for fill in fills:
                tracker.process_trade_update(fill)
            expected = (update.misc_updates or {}).get("executed_amount_base")
            if terminal and ((expected is not None and order.executed_amount_base < Decimal(str(expected)))
                             or update.new_state.name == "FILLED" and order.executed_amount_base < order.amount):
                return False
            if was_lost:
                # Native lost-order handling removes terminal records without
                # updating the saved object. The REST response is authoritative.
                order.update_with_order_update(update)
            await asyncio.wait_for(tracker.process_order_update(update), timeout=3)
            idx = self._hedge_manager.close_order_index.get(order.client_order_id)
            if idx is not None:
                idx["tracked"] = order
                idx["rest_terminal_confirmed"] = terminal
                if not terminal:
                    idx.pop("cancel_requested", None)
                self._hedge_manager._reconcile_close_orders(self.current_timestamp)
            if terminal:
                self._terminal_order_events[order.client_order_id] = update.new_state.name
            return terminal
        except Exception:
            self.logger().exception(f"[ORDER-RECONCILE] {cn} native status/fills unresolved")
            return False
        finally:
            for executor in temporary_listeners:
                executor.unregister_events()

    def _collect_open_positions(self) -> List[Tuple[str, str, Decimal, Decimal]]:
        """Returns (connector_name, trading_pair, signed_amount, entry_price) for every open position."""
        positions: List[Tuple[str, str, Decimal, Decimal]] = []
        for cn, connector in self.connectors.items():
            if not hasattr(connector, "account_positions"):
                continue
            for pos in connector.account_positions.values():
                amount = Decimal(str(pos.amount))
                direction = getattr(getattr(pos, "position_side", None), "name", None)
                if direction == "SHORT":
                    amount = -abs(amount)
                elif direction == "LONG":
                    amount = abs(amount)
                if abs(amount) > Decimal("1e-8"):
                    positions.append((cn, pos.trading_pair, amount, Decimal(str(pos.entry_price))))
        return positions

    def _send_market_close(self, cn: str, pair: str, amount: Decimal, entry_price: Decimal) -> Optional[str]:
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
            return oid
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
        lines.append("  XEMM PERPETUAL TIERED SCANNER V4 executable-profit-3")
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

        lines.append(f"  Pilot: cap ${self.config.cycle_notional_cap_quote}/venue; "
                     f"cycles {hm.realized_hedge_count}/{self.config.max_completed_cycles or 'unlimited'}; "
                     f"entries={'enabled' if self.config.entries_enabled else 'disabled'}")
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
        positions = self._collect_open_positions()
        if positions:
            lines.append("  Open positions")
            for cn, pair, amount, entry in positions:
                lines.append(f"    {cn} {pair} {amount:+f} @ {entry:f}")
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
        lines.append("  Costs: authenticated per-symbol rates; entry + two MARKET exits + reserves")

        halt_str = f"HALTED ({rm.halt_reason})" if rm.trading_halted else "OK"
        setup_str = (
            "VALIDATED" if rm.perp_setup_validated
            else ("FAILED" if rm.perp_setup_failed else "pending")
        )
        realized = hm.realized_pnl_quote_total
        unrealized = hm.unrealized_pnl_quote()
        equity_pnl = realized + unrealized
        exit_text = f"{unrealized:+.4f}" if unrealized.is_finite() else "UNAVAILABLE"
        equity_text = f"{equity_pnl:+.4f}" if equity_pnl.is_finite() else "UNAVAILABLE"
        dd_threshold = -self.config.total_amount_quote * self.config.max_drawdown_pct
        rest_age = time.time() - self._rest_scanner.last_rest_scan_ts if self._rest_scanner.last_rest_scan_ts > 0 else -1
        lines.append(
            f"  Trading: {halt_str} | Perp setup: {setup_str} | "
            f"Equity PnL: {equity_text} USDT (DD halt @ {dd_threshold:.2f}) | "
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
        # open line is the same valid liquidation snapshot used by exit decisions. The drawdown
        # halt is fed realized+unrealized, not the entry spread.
        locked_entry = rm.realized_pnl_quote(all_execs)
        locked_entry_text = f"{locked_entry:+.4f}" if locked_entry.is_finite() else "N/A (FX unavailable)"
        n_closed = hm.realized_hedge_count
        n_open = len(hm.completed_hedges) + len(hm.settling) + len(hm.active_entries)
        lines.append("\n  PnL (honest accounting):")
        lines.append(
            f"    Realized (FX at settlement): {float(realized):+.4f} USDT  "
            f"over {n_closed} hedges  [round-trip, fees incl.]"
        )
        lines.append(
            f"    Executable exit net  : {exit_text} USDT  "
            f"over {n_open} open  [depth VWAP, account fees, reserves]"
        )
        lines.append(
            f"    = Equity PnL              : {equity_text} USDT  (drives DD halt)"
        )
        lines.append(
            f"    Locked entry spread (info): {locked_entry_text}  [USDT, entry legs]"
        )

        for eid, info in {**hm.active_entries, **hm._all_hedges()}.items():
            quote = hm.exit_snapshots.get(eid, {})
            current = (quote.get("valid", False) and time.perf_counter() - quote["captured_at"] <= self.config.max_book_age_sec)
            text = (f"net={quote['market']['net']:+.6f} goal={quote['goal']:.6f} "
                    f"book_ages={quote['book_ages']} reserved={quote['reserved']}" if current else
                    f"UNAVAILABLE {quote.get('reason', 'awaiting snapshot')}")
            lines.append(f"    {info['pair']} {eid[:8]} {text} state={info.get('exit_reason', 'WAIT')}")
        lines.append(f"{'=' * 90}\n")
        return original + "\n".join(lines)
