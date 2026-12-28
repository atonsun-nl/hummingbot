import asyncio
import logging
import uuid
from collections import deque
from decimal import Decimal
from typing import TYPE_CHECKING, Dict, List, Optional

from hummingbot.connector.markets_recorder import MarketsRecorder
from hummingbot.core.data_type.common import PositionAction, PositionMode, PriceType, TradeType
from hummingbot.logger import HummingbotLogger
from hummingbot.model.position import Position

if TYPE_CHECKING:
    from hummingbot.strategy.strategy_v2_base import StrategyV2Base

from hummingbot.strategy_v2.executors.arbitrage_executor.arbitrage_executor import ArbitrageExecutor
from hummingbot.strategy_v2.executors.data_types import PositionSummary
from hummingbot.strategy_v2.executors.dca_executor.dca_executor import DCAExecutor
from hummingbot.strategy_v2.executors.grid_executor.grid_executor import GridExecutor
from hummingbot.strategy_v2.executors.lp_executor.lp_executor import LPExecutor
from hummingbot.strategy_v2.executors.order_executor.order_executor import OrderExecutor
from hummingbot.strategy_v2.executors.position_executor.position_executor import PositionExecutor
from hummingbot.strategy_v2.executors.twap_executor.twap_executor import TWAPExecutor
from hummingbot.strategy_v2.executors.xemm_executor.xemm_executor import XEMMExecutor
from hummingbot.strategy_v2.models.base import RunnableStatus
from hummingbot.strategy_v2.models.executor_actions import (
    CreateExecutorAction,
    ExecutorAction,
    StopExecutorAction,
    StoreExecutorAction,
)
from hummingbot.strategy_v2.models.executors import CloseType
from hummingbot.strategy_v2.models.executors_info import ExecutorInfo, PerformanceReport


class PositionHold:
    def __init__(self, connector_name: str, trading_pair: str, side: TradeType = None):
        self.connector_name = connector_name
        self.trading_pair = trading_pair
        self.side = side
        self.value_in_usdt = False
        self.db_id = None
        self.valuation_uncertain = False
        self.superseded_db_ids: List[str] = []
        # Store only client order IDs
        self.order_ids = set()

        # Net position tracking (positive = long, negative = short)
        self.net_amount_base = Decimal("0")
        self.avg_entry_price = Decimal("0")

        # Accumulated metrics
        self.realized_pnl_quote = Decimal("0")
        self.volume_traded_quote = Decimal("0")
        self.cum_fees_quote = Decimal("0")

        # Separate tracking for buys and sells (for logging/diagnostics)
        self.buy_amount_base = Decimal("0")
        self.buy_amount_quote = Decimal("0")
        self.sell_amount_base = Decimal("0")
        self.sell_amount_quote = Decimal("0")

    def _process_order(self, is_buy: bool, amount_base: Decimal, amount_quote: Decimal):
        """
        Process an order incrementally: realize PnL when reducing position,
        update avg_entry_price when adding to position.
        """
        if amount_base == 0:
            return

        order_price = amount_quote / amount_base
        is_reducing = (self.net_amount_base > 0 and not is_buy) or (self.net_amount_base < 0 and is_buy)

        if is_reducing:
            abs_net = abs(self.net_amount_base)
            matched = min(amount_base, abs_net)

            # Realize PnL on matched portion
            if self.net_amount_base > 0:
                self.realized_pnl_quote += (order_price - self.avg_entry_price) * matched
            else:
                self.realized_pnl_quote += (self.avg_entry_price - order_price) * matched

            excess = amount_base - matched
            if excess > 0:
                # Position flipped to opposite side
                self.net_amount_base = excess if is_buy else -excess
                self.avg_entry_price = order_price
            elif matched == abs_net:
                # Position fully closed
                self.net_amount_base = Decimal("0")
                self.avg_entry_price = Decimal("0")
            else:
                # Position partially reduced, avg_entry_price stays the same
                if self.net_amount_base > 0:
                    self.net_amount_base -= matched
                else:
                    self.net_amount_base += matched
        else:
            # Adding to position or first order
            if self.net_amount_base == 0:
                self.net_amount_base = amount_base if is_buy else -amount_base
                self.avg_entry_price = order_price
            else:
                abs_net = abs(self.net_amount_base)
                total_cost = self.avg_entry_price * abs_net + amount_quote
                new_abs = abs_net + amount_base
                self.avg_entry_price = total_cost / new_abs
                self.net_amount_base = new_abs if is_buy else -new_abs

    def add_orders_from_executor(self, executor: ExecutorInfo):
        custom_info = executor.custom_info
        if "held_position_orders" not in custom_info or len(custom_info["held_position_orders"]) == 0:
            logging.getLogger(__name__).warning(
                f"PositionHold.add_orders: executor {executor.id[:8]} has no held_position_orders. "
                f"close_type={executor.close_type} side={executor.config.side} "
                f"level_id={custom_info.get('level_id', 'N/A')}"
            )
            return

        self.add_orders(custom_info["held_position_orders"], executor.config.side, custom_info.get("level_id", "N/A"))

    def add_orders(self, orders, executor_side, level_id="N/A"):
        for order in orders:
            # Skip if we've already processed this order
            order_id = order.get("client_order_id")
            if order_id in self.order_ids:
                logging.getLogger(__name__).debug(
                    f"PositionHold.add_orders: skipping duplicate order {order_id}"
                )
                continue

            # Add the order ID to our set
            self.order_ids.add(order_id)

            # Update metrics incrementally
            executed_amount_base = Decimal(str(order.get("executed_amount_base", 0)))
            executed_amount_quote = Decimal(str(order.get("executed_amount_quote", 0)))

            is_buy = order.get("trade_type") == "BUY"
            order_type_label = order.get("order_type", "N/A")
            position_action = order.get("position", "N/A")

            # Snapshot before
            prev_net = self.net_amount_base

            # Update volume traded in quote
            self.volume_traded_quote += executed_amount_quote

            # Update buy/sell totals (for logging/diagnostics)
            if is_buy:
                self.buy_amount_base += executed_amount_base
                self.buy_amount_quote += executed_amount_quote
            else:
                self.sell_amount_base += executed_amount_base
                self.sell_amount_quote += executed_amount_quote

            # Update fees (tx fees paid)
            self.cum_fees_quote += Decimal(str(order.get("cumulative_fee_paid_quote", 0)))

            # Process order for incremental PnL calculation
            self._process_order(is_buy, executed_amount_base, executed_amount_quote)

            logging.getLogger(__name__).debug(
                f"PositionHold.add_orders: {self.trading_pair} | "
                f"order={order_id[:12] if order_id else 'N/A'} | "
                f"trade_type={'BUY' if is_buy else 'SELL'} | "
                f"order_type={order_type_label} | position_action={position_action} | "
                f"amount_base={executed_amount_base} amount_quote={executed_amount_quote:.2f} | "
                f"executor_side={executor_side} level={level_id} | "
                f"net_before={prev_net} -> net_after={self.net_amount_base} | "
                f"avg_entry={self.avg_entry_price:.4f} realized_pnl={self.realized_pnl_quote:.4f} | "
                f"buy_total={self.buy_amount_base} sell_total={self.sell_amount_base}"
            )

    def get_position_summary(self, mid_price: Decimal):
        abs_amount = abs(self.net_amount_base)
        is_net_long = self.net_amount_base >= 0

        # Calculate unrealized PnL for remaining open position
        unrealized_pnl_quote = Decimal("0")
        if abs_amount > 0:
            if is_net_long:
                unrealized_pnl_quote = (mid_price - self.avg_entry_price) * abs_amount
            else:
                unrealized_pnl_quote = (self.avg_entry_price - mid_price) * abs_amount

        summary = PositionSummary(
            connector_name=self.connector_name,
            trading_pair=self.trading_pair,
            volume_traded_quote=self.volume_traded_quote,
            amount=abs_amount,
            side=TradeType.BUY if is_net_long else TradeType.SELL,
            breakeven_price=self.avg_entry_price,
            unrealized_pnl_quote=unrealized_pnl_quote,
            realized_pnl_quote=self.realized_pnl_quote,
            cum_fees_quote=self.cum_fees_quote)

        logging.getLogger(__name__).debug(
            f"PositionHold.summary: {self.trading_pair} | "
            f"net={'LONG' if is_net_long else 'SHORT'} {abs_amount} @ entry={self.avg_entry_price:.4f} | "
            f"unrealized_pnl={unrealized_pnl_quote:.4f} realized_pnl={self.realized_pnl_quote:.4f} | "
            f"mid_price={mid_price:.4f} orders={len(self.order_ids)}"
        )
        return summary


class ExecutorOrchestrator:
    """
    Orchestrator for various executors.
    """
    _logger = None
    _XEMM_BUCKETS = ("NET", "BUY", "SELL")
    _ORDINARY_BUCKET = "STANDARD"
    _DB_DECIMAL_TOLERANCE = Decimal("0.000001")
    _executor_mapping = {
        "position_executor": PositionExecutor,
        "grid_executor": GridExecutor,
        "dca_executor": DCAExecutor,
        "arbitrage_executor": ArbitrageExecutor,
        "twap_executor": TWAPExecutor,
        "xemm_executor": XEMMExecutor,
        "order_executor": OrderExecutor,
        "lp_executor": LPExecutor,
    }

    @classmethod
    def logger(cls) -> HummingbotLogger:
        if cls._logger is None:
            cls._logger = logging.getLogger(__name__)
        return cls._logger

    def __init__(self,
                 strategy: "StrategyV2Base",
                 executors_update_interval: float = 1.0,
                 executors_max_retries: int = 10,
                 initial_positions_by_controller: Optional[dict] = None):
        self.strategy = strategy
        self.executors_update_interval = executors_update_interval
        self.executors_max_retries = executors_max_retries
        self.active_executors = {}
        self.positions_held = {}
        self.executors_ids_position_held = deque(maxlen=50)
        self.cached_performance = {}
        self.initial_positions_by_controller = initial_positions_by_controller or {}
        self._initial_positions_initialized = False
        self._initialize_cached_performance()

    def _position_mode_for_market(self, connector_name: str):
        connector = self.strategy.connectors.get(connector_name)
        config_mode = getattr(getattr(self.strategy, "config", None), "position_mode", None)
        return config_mode or getattr(connector, "position_mode", None)

    @staticmethod
    def _executor_sort_key(executor: ExecutorInfo):
        return (executor.timestamp, executor.close_timestamp or 0, executor.id)

    @staticmethod
    def _hold_from_db_row(db_position: Position, value_in_usdt: bool, bucket_side: Optional[TradeType]) -> PositionHold:
        position_hold = PositionHold(db_position.connector_name, db_position.trading_pair, bucket_side)
        position_hold.value_in_usdt = value_in_usdt
        position_hold.db_id = db_position.id
        position_hold.volume_traded_quote = db_position.volume_traded_quote
        position_hold.cum_fees_quote = db_position.cum_fees_quote
        if db_position.side == "BUY":
            position_hold.net_amount_base = db_position.amount
            position_hold.buy_amount_base = db_position.amount
            position_hold.buy_amount_quote = db_position.amount * db_position.breakeven_price
        else:
            position_hold.net_amount_base = -db_position.amount
            position_hold.sell_amount_base = db_position.amount
            position_hold.sell_amount_quote = db_position.amount * db_position.breakeven_price
        position_hold.avg_entry_price = db_position.breakeven_price
        position_hold.realized_pnl_quote = getattr(db_position, "realized_pnl_quote", Decimal("0"))
        return position_hold

    @staticmethod
    def _apply_xemm_leg(position: PositionHold, info: ExecutorInfo, leg: str, side: TradeType):
        data = info.custom_info
        base = Decimal(str(data[f"{leg}_filled_base"]))
        if base <= 0:
            return
        position.add_orders([{
            "client_order_id": f"{info.id}:{leg}",
            "trade_type": side.name,
            "executed_amount_base": base,
            "executed_amount_quote": data[f"{leg}_filled_notional_native"],
            "cumulative_fee_paid_quote": data[f"{leg}_entry_fee"],
        }], side)

    @classmethod
    def _summary_matches_row(cls, position: PositionHold, row: Position) -> bool:
        tol = cls._DB_DECIMAL_TOLERANCE
        summary = position.get_position_summary(Decimal("0"))
        if abs(summary.amount - row.amount) > tol:
            return False
        if summary.amount > tol and summary.side.name != row.side:
            return False
        return (
            abs(summary.volume_traded_quote - row.volume_traded_quote) <= tol
            and abs(summary.cum_fees_quote - row.cum_fees_quote) <= tol
            and abs(summary.realized_pnl_quote - getattr(row, "realized_pnl_quote", Decimal("0"))) <= tol
            and abs(summary.breakeven_price - row.breakeven_price) <= tol
        )

    @classmethod
    def _replay_xemm_snapshots(cls, connector_name: str, trading_pair: str, legs, side_filter: Optional[TradeType] = None):
        hold = PositionHold(connector_name, trading_pair, side_filter)
        hold.value_in_usdt = True
        snapshots = []
        for info, leg, side in legs:
            if side_filter is not None and side != side_filter:
                continue
            cls._apply_xemm_leg(hold, info, leg, side)
            snap = PositionHold(connector_name, trading_pair, side_filter)
            snap.value_in_usdt = True
            snap.net_amount_base = hold.net_amount_base
            snap.avg_entry_price = hold.avg_entry_price
            snap.realized_pnl_quote = hold.realized_pnl_quote
            snap.volume_traded_quote = hold.volume_traded_quote
            snap.cum_fees_quote = hold.cum_fees_quote
            snapshots.append(snap)
        return hold, snapshots

    def _replay_ordinary_snapshots(self, connector_name: str, trading_pair: str,
                                   executors: List[ExecutorInfo], side_filter: Optional[TradeType] = None):
        hold = PositionHold(connector_name, trading_pair, side_filter)
        snapshots = []
        for info in executors:
            if side_filter is not None and self._determine_position_side(info) != side_filter:
                continue
            if not info.custom_info.get("held_position_orders"):
                continue
            hold.add_orders_from_executor(info)
            snap = PositionHold(connector_name, trading_pair, side_filter)
            snap.net_amount_base = hold.net_amount_base
            snap.avg_entry_price = hold.avg_entry_price
            snap.realized_pnl_quote = hold.realized_pnl_quote
            snap.volume_traded_quote = hold.volume_traded_quote
            snap.cum_fees_quote = hold.cum_fees_quote
            snapshots.append(snap)
        return hold, snapshots

    def _consolidate_legacy_xemm_rows(self, rows: List[Position], connector_name: str,
                                      trading_pair: str, xemm_legs) -> PositionHold:
        ordered = sorted(rows, key=lambda r: (r.timestamp, r.id))
        latest = ordered[-1]
        if len(ordered) == 1:
            return self._hold_from_db_row(latest, True, None)

        earlier = ordered[:-1]
        earlier_ids = [r.id for r in earlier]
        final_hold, snapshots = self._replay_xemm_snapshots(connector_name, trading_pair, xemm_legs, None)

        # Case A: full replay cumulative supersession (latest matches final replay, earlier match prefixes)
        if snapshots and self._summary_matches_row(final_hold, latest):
            idx = 0
            matched_all = True
            for row in earlier:
                found = next(
                    (i for i in range(idx, len(snapshots) - 1) if self._summary_matches_row(snapshots[i], row)),
                    None,
                )
                if found is None:
                    matched_all = False
                    break
                idx = found + 1
            if matched_all:
                hold = self._hold_from_db_row(latest, True, None)
                hold.superseded_db_ids = earlier_ids
                return hold

        # Case B: suffix cumulative supersession for 2 rows when pre-older history was pruned
        if len(ordered) == 2 and xemm_legs:
            for k in range(len(xemm_legs)):
                seeded = self._hold_from_db_row(ordered[0], True, None)
                for info, leg, side in xemm_legs[k:]:
                    self._apply_xemm_leg(seeded, info, leg, side)
                if self._summary_matches_row(seeded, latest):
                    hold = self._hold_from_db_row(latest, True, None)
                    hold.superseded_db_ids = earlier_ids
                    return hold

        # Case C: disjoint BUY/SELL side snapshots for 2 rows matching side-filtered replays
        if len(ordered) == 2 and {r.side for r in ordered} == {"BUY", "SELL"} and xemm_legs:
            buy_row = next(r for r in ordered if r.side == "BUY")
            sell_row = next(r for r in ordered if r.side == "SELL")
            buy_hold, _ = self._replay_xemm_snapshots(connector_name, trading_pair, xemm_legs, TradeType.BUY)
            sell_hold, _ = self._replay_xemm_snapshots(connector_name, trading_pair, xemm_legs, TradeType.SELL)
            if self._summary_matches_row(buy_hold, buy_row) and self._summary_matches_row(sell_hold, sell_row):
                final_hold.db_id = latest.id
                final_hold.superseded_db_ids = earlier_ids
                return final_hold

        # Case D: missing/ambiguous history; never naively sum
        self.logger().warning(
            f"Ambiguous legacy ONEWAY XEMM snapshots for {connector_name}.{trading_pair} "
            f"(kept={latest.id}, superseded={earlier_ids}); marking valuation uncertain."
        )
        hold = self._hold_from_db_row(latest, True, None)
        hold.superseded_db_ids = earlier_ids
        hold.valuation_uncertain = True
        return hold

    def _initialize_cached_performance(self):
        """
        Initialize cached performance by querying the database for stored executors and positions.
        If initial positions are provided for a controller, skip loading database positions for that controller.
        """
        recorder = MarketsRecorder.get_instance()
        db_executors = recorder.get_all_executors()
        db_positions = recorder.get_all_positions()
        controller_ids = list(self.strategy.controllers)

        xemm_legs_by_market = {}
        ordinary_executors_by_market = {}
        for executor in sorted(db_executors, key=self._executor_sort_key):
            if executor.close_type != CloseType.POSITION_HOLD:
                continue
            if self._is_perp_xemm(executor):
                for leg, market, side in self._xemm_position_legs(executor):
                    if Decimal(str(executor.custom_info.get(f"{leg}_filled_base", 0))) > 0:
                        market_key = (executor.controller_id, market.connector_name, market.trading_pair)
                        xemm_legs_by_market.setdefault(market_key, []).append((executor, leg, side))
            else:
                connector_name = getattr(executor.config, "connector_name", None)
                trading_pair = getattr(executor.config, "trading_pair", None)
                if connector_name and trading_pair:
                    market_key = (executor.controller_id, connector_name, trading_pair)
                    ordinary_executors_by_market.setdefault(market_key, []).append(executor)

        if not controller_ids and (
            any(controller_id == "main" for controller_id, _, _ in xemm_legs_by_market)
            or any(position.controller_id == "main" and position.xemm_bucket in self._XEMM_BUCKETS
                   for position in db_positions)
        ):
            controller_ids.append("main")

        for controller_id in controller_ids:
            if controller_id not in self.cached_performance:
                self.cached_performance[controller_id] = PerformanceReport()
                self.active_executors[controller_id] = []
                self.positions_held[controller_id] = []
        for executor in db_executors:
            controller_id = executor.controller_id
            if controller_id not in controller_ids:
                continue
            self._update_cached_performance(controller_id, executor)

        # Load positions from database only for controllers without initial position overrides
        positions_by_market = {}
        for position in db_positions:
            controller_id = position.controller_id
            if controller_id in self.initial_positions_by_controller or controller_id not in controller_ids:
                continue
            if (position.connector_name not in self.strategy.markets or
                    position.trading_pair not in self.strategy.markets.get(position.connector_name, set())):
                self.logger().warning(f"Skipping position for {position.connector_name}.{position.trading_pair} - "
                                      f"not available in current strategy markets")
                continue
            market_key = (controller_id, position.connector_name, position.trading_pair)
            positions_by_market.setdefault(market_key, []).append(position)

        for market_key, rows in positions_by_market.items():
            controller_id, connector_name, trading_pair = market_key
            mode = self._position_mode_for_market(connector_name)
            is_hedge = mode == PositionMode.HEDGE
            xemm_legs = xemm_legs_by_market.get(market_key, [])
            ordinary_executors = ordinary_executors_by_market.get(market_key, [])
            explicit_xemm_buckets = set()
            legacy_xemm_oneway = []

            for row in rows:
                if row.xemm_bucket in self._XEMM_BUCKETS:
                    explicit_xemm_buckets.add(row.xemm_bucket)

            for row in rows:
                side = TradeType.BUY if row.side == "BUY" else TradeType.SELL
                if row.xemm_bucket in self._XEMM_BUCKETS:
                    bucket_side = None if row.xemm_bucket == "NET" else TradeType[row.xemm_bucket]
                    self.positions_held[controller_id].append(self._hold_from_db_row(row, True, bucket_side))
                    continue
                if row.xemm_bucket == self._ORDINARY_BUCKET:
                    self.positions_held[controller_id].append(self._hold_from_db_row(row, False, side))
                    continue

                # Legacy NULL xemm_bucket classification
                candidate_bucket = side.name if is_hedge else "NET"
                has_xemm_for_candidate = (
                    any(leg_side == side for _, _, leg_side in xemm_legs) if is_hedge else bool(xemm_legs)
                )
                # 1. No XEMM POSITION_HOLD executor for this market (or side in HEDGE) -> ordinary
                if not has_xemm_for_candidate:
                    self.positions_held[controller_id].append(self._hold_from_db_row(row, False, side))
                    continue
                # 2. Explicit XEMM row already exists for candidate bucket -> ordinary
                if candidate_bucket in explicit_xemm_buckets:
                    self.positions_held[controller_id].append(self._hold_from_db_row(row, False, side))
                    continue
                # 3. Only XEMM executors and no ordinary executors -> legacy XEMM
                if not ordinary_executors:
                    if is_hedge:
                        self.positions_held[controller_id].append(self._hold_from_db_row(row, True, side))
                    else:
                        legacy_xemm_oneway.append(row)
                    continue
                # 4. Both ordinary and XEMM executors exist and no explicit XEMM bucket -> replay to classify
                side_filter = side if is_hedge else None
                _, xemm_snaps = self._replay_xemm_snapshots(connector_name, trading_pair, xemm_legs, side_filter)
                _, ord_snaps = self._replay_ordinary_snapshots(
                    connector_name, trading_pair, ordinary_executors, side_filter
                )
                matches_xemm = any(self._summary_matches_row(snap, row) for snap in xemm_snaps)
                matches_ord = any(self._summary_matches_row(snap, row) for snap in ord_snaps)
                if matches_xemm and not matches_ord:
                    if is_hedge:
                        self.positions_held[controller_id].append(self._hold_from_db_row(row, True, side))
                    else:
                        legacy_xemm_oneway.append(row)
                elif matches_ord and not matches_xemm:
                    self.positions_held[controller_id].append(self._hold_from_db_row(row, False, side))
                else:
                    self.logger().warning(
                        f"Cannot reliably classify legacy position {row.id} for {connector_name}.{trading_pair}; "
                        f"keeping native valuation with uncertain flag."
                    )
                    hold = self._hold_from_db_row(row, False, side)
                    hold.valuation_uncertain = True
                    self.positions_held[controller_id].append(hold)

            if legacy_xemm_oneway:
                self.positions_held[controller_id].append(
                    self._consolidate_legacy_xemm_rows(legacy_xemm_oneway, connector_name, trading_pair, xemm_legs)
                )

    def _update_cached_performance(self, controller_id: str, executor_info: ExecutorInfo):
        """
        Update the cached performance for a specific controller with an executor's information.
        """
        if controller_id not in self.cached_performance:
            self.cached_performance[controller_id] = PerformanceReport()
        report = self.cached_performance[controller_id]
        # Held positions own their PnL and fees after handoff.
        if executor_info.close_type != CloseType.POSITION_HOLD:
            self._refresh_quote_valuation(executor_info)
            if not executor_info.pnl_available or not executor_info.fees_available:
                if not hasattr(self, "_pending_quote_valuations"):
                    self._pending_quote_valuations = {}
                self._pending_quote_valuations[(controller_id, executor_info.id)] = executor_info.model_copy(deep=True)
            if executor_info.pnl_available and executor_info.fees_available:
                report.realized_pnl_quote += executor_info.net_pnl_quote
                report.cum_fees_quote += executor_info.cum_fees_quote
            report.volume_traded += executor_info.filled_amount_quote
        if executor_info.close_type:
            report.close_type_counts[executor_info.close_type] = report.close_type_counts.get(executor_info.close_type,
                                                                                              0) + 1

    def _load_position_from_db(self, controller_id: str, db_position: Position, legacy_xemm: bool = False):
        """
        Load a position from the database and recreate it as a PositionHold object.
        Since the database only stores net position data, we reconstruct the PositionHold
        with the assumption that it represents the remaining net position.
        """
        side = TradeType.BUY if db_position.side == "BUY" else TradeType.SELL
        bucket = db_position.xemm_bucket
        if bucket == self._ORDINARY_BUCKET:
            value_in_usdt = False
            bucket_side = side
        elif bucket in self._XEMM_BUCKETS:
            value_in_usdt = True
            bucket_side = None if bucket == "NET" else TradeType[bucket]
        elif bucket is None and legacy_xemm:
            mode = self._position_mode_for_market(db_position.connector_name)
            value_in_usdt = True
            bucket_side = side if mode == PositionMode.HEDGE else None
        else:
            value_in_usdt = False
            bucket_side = side
        position_hold = self._hold_from_db_row(db_position, value_in_usdt, bucket_side)
        self.positions_held[controller_id].append(position_hold)

    def initialize_initial_positions(self):
        """
        Initialize initial positions from config overrides.
        Must be called after connectors are ready (order books available).
        """
        if self._initial_positions_initialized:
            return
        self._initial_positions_initialized = True
        self._create_initial_positions()

    def _create_initial_positions(self):
        """
        Create initial positions from config overrides.
        Quote amounts are calculated using current mid_price.
        """
        for controller_id, initial_positions in self.initial_positions_by_controller.items():
            if controller_id not in self.cached_performance:
                self.cached_performance[controller_id] = PerformanceReport()
                self.active_executors[controller_id] = []
                self.positions_held[controller_id] = []

            for position_config in initial_positions:
                # Get mid_price for quote amount calculation
                mid_price = self.strategy.market_data_provider.get_price_by_type(
                    position_config.connector_name, position_config.trading_pair, PriceType.MidPrice
                )
                quote_amount = position_config.amount * mid_price

                # Create PositionHold object
                position_hold = PositionHold(
                    position_config.connector_name,
                    position_config.trading_pair,
                    position_config.side
                )

                # Set net position and avg entry price
                if position_config.side == TradeType.BUY:
                    position_hold.net_amount_base = position_config.amount
                    position_hold.buy_amount_base = position_config.amount
                    position_hold.buy_amount_quote = quote_amount
                else:
                    position_hold.net_amount_base = -position_config.amount
                    position_hold.sell_amount_base = position_config.amount
                    position_hold.sell_amount_quote = quote_amount
                position_hold.avg_entry_price = mid_price

                # Add to positions held
                self.positions_held[controller_id].append(position_hold)

                self.logger().info(f"Created initial position for controller {controller_id}: {position_config.amount} "
                                   f"{position_config.side.name} {position_config.trading_pair} on {position_config.connector_name}")

    def _all_executors_done(self) -> bool:
        return all(executor.executor_info.is_done
                   for executors_list in self.active_executors.values()
                   for executor in executors_list)

    def _executors_shutdown_signature(self) -> tuple:
        """
        Observable shutdown progress across all executors. Any change — a status or
        close_type transition, an executor finishing, or an internal state advance the
        executor reports through custom_info["state"] (e.g. an LP unwind moving from
        CLOSING to SWAPPING) — counts as progress and earns the shutdown wait more time.
        """
        signature = []
        for executors_list in self.active_executors.values():
            for executor in executors_list:
                info = executor.executor_info
                signature.append((
                    executor.config.id,
                    executor.status,
                    info.is_done,
                    executor.close_type,
                    str(info.custom_info.get("state")),
                ))
        return tuple(signature)

    async def stop(self, max_executors_close_attempts: int = 3):
        """
        Stop the orchestrator task and all active executors.

        Executors that are already SHUTTING_DOWN keep the close_type their controller
        chose; the wait extends while executors make observable progress (an on-chain
        unwind takes several ticks); and any executor still unfinished at the deadline
        is force-stopped synchronously, converting whatever it executed into a
        position hold so no exposure goes untracked.
        """
        for controller_id, executors_list in self.active_executors.items():
            for executor in executors_list:
                if executor.is_closed or executor.status == RunnableStatus.SHUTTING_DOWN:
                    # A SHUTTING_DOWN executor already had its close_type chosen (by a
                    # StopExecutorAction or its own logic). Calling early_stop again
                    # would overwrite it with this type's default keep_position — e.g.
                    # flipping an LP mid-unwind from EARLY_STOP to POSITION_HOLD, which
                    # silently skips its close-out swap.
                    continue
                executor.early_stop()

        # Wait for executors to finish, extending the deadline while any of them makes
        # observable progress. max_executors_close_attempts keeps its historical
        # meaning as a budget of ~2s units, but the budget now bounds *stall* time
        # rather than total time: a draining grid or a mid-swap LP keeps earning time,
        # while a hung executor still hits the deadline.
        poll_interval = 1.0
        stall_budget = max_executors_close_attempts * 2.0
        hard_cap = max(30.0, stall_budget)
        elapsed = stalled = 0.0
        last_signature = None
        while not self._all_executors_done():
            if stalled >= stall_budget or elapsed >= hard_cap:
                break
            if last_signature is None:
                last_signature = self._executors_shutdown_signature()
            await asyncio.sleep(poll_interval)
            elapsed += poll_interval
            signature = self._executors_shutdown_signature()
            if signature != last_signature:
                stalled = 0.0
                last_signature = signature
            else:
                stalled += poll_interval

        unfinished_executors = [
            (controller_id, executor)
            for controller_id, executors_list in self.active_executors.items()
            for executor in executors_list
            if not executor.executor_info.is_done
        ]
        if unfinished_executors:
            executor_ids = [executor.config.id for _, executor in unfinished_executors]
            self.logger().error(
                f"Executors {executor_ids} did not finish closing before shutdown. "
                f"Force-stopping them and converting executed exposure into position holds.")
            for controller_id, executor in unfinished_executors:
                try:
                    executor.force_stop_with_position_hold()
                except Exception:
                    self.logger().exception(
                        f"Error forcing executor {executor.config.id} for controller {controller_id} to stop.")

        # Convert executors that ended holding exposure into persisted position records
        # while connector prices and strategy market registrations are still available.
        self._update_positions_from_done_executors()
        # Store all positions and executors
        self.store_all_positions()
        self.store_all_executors()
        # Clear executors and trigger garbage collection
        self.active_executors.clear()

    def store_all_positions(self):
        """
        Store or update all positions in the database.
        """
        markets_recorder = MarketsRecorder.get_instance()
        for controller_id, positions_list in self.positions_held.items():
            if controller_id is None:
                self.logger().warning(f"Skipping {len(positions_list)} position(s) with no controller_id")
                continue
            for position in positions_list:
                # Skip if the connector/trading pair is not in the current strategy markets
                if (position.connector_name not in self.strategy.markets or
                        position.trading_pair not in self.strategy.markets.get(position.connector_name, set())):
                    self.logger().warning(f"Skipping position storage for {position.connector_name}.{position.trading_pair} - "
                                          f"not available in current strategy markets")
                    continue
                mid_price = self.strategy.market_data_provider.get_price_by_type(
                    position.connector_name, position.trading_pair, PriceType.MidPrice)
                position_summary = position.get_position_summary(mid_price if not mid_price.is_nan() else Decimal("0"))

                if position.value_in_usdt:
                    xemm_bucket = position.side.name if position.side is not None else "NET"
                else:
                    xemm_bucket = self._ORDINARY_BUCKET
                record_side = (
                    position.side.name
                    if position_summary.amount == 0 and position.side is not None
                    else position_summary.side.name
                )
                position_record = Position(
                    id=position.db_id or str(uuid.uuid4()),
                    controller_id=controller_id,
                    connector_name=position_summary.connector_name,
                    trading_pair=position_summary.trading_pair,
                    side=record_side,
                    xemm_bucket=xemm_bucket,
                    timestamp=int(self.strategy.current_timestamp * 1e3),
                    volume_traded_quote=position_summary.volume_traded_quote,
                    amount=position_summary.amount,
                    breakeven_price=position_summary.breakeven_price,
                    unrealized_pnl_quote=position_summary.unrealized_pnl_quote,
                    realized_pnl_quote=position_summary.realized_pnl_quote,
                    cum_fees_quote=position_summary.cum_fees_quote,
                )
                # Store or update the position in the database
                superseded_ids = getattr(position, "superseded_db_ids", None)
                if superseded_ids:
                    markets_recorder.update_or_store_position(position_record, superseded_ids=superseded_ids)
                else:
                    markets_recorder.update_or_store_position(position_record)

        # Clear all positions after storing (avoid modifying list while iterating)
        self.positions_held.clear()

    def store_all_executors(self):
        for controller_id, executors_list in self.active_executors.items():
            for executor in executors_list:
                # Store the executor in the database
                MarketsRecorder.get_instance().store_or_update_executor(executor)
                self._update_cached_performance(controller_id, executor.executor_info)
        # Remove the executors from the list
        self.active_executors = {}

    def execute_action(self, action: ExecutorAction):
        """
        Execute the action and handle executors based on action type.
        """
        controller_id = action.controller_id
        if controller_id is None:
            self.logger().error(f"Received action with controller_id=None: {action}. "
                                "Check that the controller config has a valid 'id' field.")
            return
        if controller_id not in self.cached_performance:
            self.active_executors[controller_id] = []
            self.positions_held[controller_id] = []
            self.cached_performance[controller_id] = PerformanceReport()

        if isinstance(action, CreateExecutorAction):
            self.create_executor(action)
        elif isinstance(action, StopExecutorAction):
            self.stop_executor(action)
        elif isinstance(action, StoreExecutorAction):
            self.store_executor(action)

    def execute_actions(self, actions: List[ExecutorAction]):
        """
        Execute a list of actions.
        """
        for action in actions:
            self.execute_action(action)

    def create_executor(self, action: CreateExecutorAction):
        """
        Create an executor based on the configuration in the action.
        """
        controller_id = action.controller_id
        executor_config = action.executor_config

        # For now, we replace the controller ID in the executor config with the actual controller object to mantain
        # compa
        executor_config.controller_id = controller_id

        executor_class = self._executor_mapping.get(executor_config.type)
        if executor_class is not None:
            executor = executor_class(
                strategy=self.strategy,
                config=executor_config,
                update_interval=self.executors_update_interval,
                max_retries=self.executors_max_retries,
            )
        else:
            raise ValueError("Unsupported executor config type")

        executor.start()
        self.active_executors[controller_id].append(executor)
        # MarketsRecorder.get_instance().store_or_update_executor(executor)
        self.logger().debug(f"Created {type(executor).__name__} for controller {controller_id}")

    def stop_executor(self, action: StopExecutorAction):
        """
        Stop an executor based on the action details.
        """
        controller_id = action.controller_id
        executor_id = action.executor_id

        executor = next(
            (executor for executor in self.active_executors[controller_id] if executor.config.id == executor_id),
            None)
        if not executor:
            self.logger().error(f"Executor ID {executor_id} not found for controller {controller_id}.")
            return
        executor.early_stop(action.keep_position)

    def _update_positions_from_done_executors(self):
        """
        Update positions from executors that are done but haven't been processed yet.
        This is called before generating reports to ensure position state is current.
        """
        for controller_id, executors_list in self.active_executors.items():
            # Filter executors that need position updates
            executors_to_process = [
                executor for executor in executors_list
                if (executor.executor_info.is_done and
                    executor.executor_info.close_type == CloseType.POSITION_HOLD and
                    executor.executor_info.config.id not in self.executors_ids_position_held)
            ]

            # Skip if no executors to process
            if not executors_to_process:
                continue

            positions = self.positions_held.setdefault(controller_id, [])

            for executor in executors_to_process:
                executor_info = executor.executor_info
                if self._is_perp_xemm(executor_info):
                    self._hold_xemm_positions(positions, executor_info)
                    self.executors_ids_position_held.append(executor_info.config.id)
                    continue

                # Determine position side (handling perpetual markets)
                position_side = self._determine_position_side(executor_info)

                held_orders = executor_info.custom_info.get("held_position_orders", [])
                held_summary = [
                    f"{o.get('trade_type')}:{o.get('executed_amount_base')}@{o.get('position', 'N/A')}"
                    for o in held_orders
                ]

                self.logger().debug(
                    f"Processing POSITION_HOLD executor: {executor_info.id[:8]} | "
                    f"controller={controller_id} | side={executor_info.config.side} | "
                    f"level={executor_info.custom_info.get('level_id', 'N/A')} | "
                    f"position_side_resolved={position_side} | "
                    f"held_orders({len(held_orders)}): {held_summary} | "
                    f"existing_positions={len(positions)}"
                )

                # Find or create position
                existing_position = self._find_existing_position(positions, executor_info, position_side)

                if existing_position:
                    existing_position.add_orders_from_executor(executor_info)
                    self.logger().debug(
                        f"Merged executor {executor_info.id[:8]} into existing position: "
                        f"net={existing_position.net_amount_base} avg_entry={existing_position.avg_entry_price:.4f}"
                    )
                else:
                    # Create new position (handles both spot/perp and LP)
                    assigned_side = position_side
                    self.logger().debug(
                        f"Creating new PositionHold for executor {executor_info.id[:8]} with side={assigned_side}"
                    )
                    position = PositionHold(
                        executor_info.connector_name,
                        executor_info.trading_pair,
                        assigned_side
                    )
                    position.add_orders_from_executor(executor_info)
                    positions.append(position)
                self.executors_ids_position_held.append(executor_info.config.id)

    @staticmethod
    def _is_perp_xemm(info: ExecutorInfo) -> bool:
        return info.type == "xemm_executor" and "maker_filled_notional_native" in info.custom_info

    @staticmethod
    def _xemm_position_legs(info: ExecutorInfo):
        buying, selling = info.config.buying_market, info.config.selling_market
        maker_side = info.config.maker_side
        maker, taker = (buying, selling) if maker_side == TradeType.BUY else (selling, buying)
        taker_side = TradeType.SELL if maker_side == TradeType.BUY else TradeType.BUY
        return (("maker", maker, maker_side), ("taker", taker, taker_side))

    def _hold_xemm_positions(self, positions, info):
        data = info.custom_info
        for leg, market, side in self._xemm_position_legs(info):
            base = Decimal(str(data[f"{leg}_filled_base"]))
            if base <= 0:
                continue
            connector = self.strategy.connectors.get(market.connector_name)
            bucket = side if getattr(connector, "position_mode", None) == PositionMode.HEDGE else None
            position = next((p for p in positions if p.value_in_usdt and p.connector_name == market.connector_name
                             and p.trading_pair == market.trading_pair and p.side == bucket), None)
            if position is None:
                position = PositionHold(market.connector_name, market.trading_pair, bucket)
                position.value_in_usdt = True
                positions.append(position)
            position.add_orders([{
                "client_order_id": f"{info.id}:{leg}",
                "trade_type": side.name,
                "executed_amount_base": base,
                "executed_amount_quote": data[f"{leg}_filled_notional_native"],
                "cumulative_fee_paid_quote": data[f"{leg}_entry_fee"],
            }], side)

    def _determine_position_side(self, executor_info: ExecutorInfo) -> Optional[TradeType]:
        """
        Determine the position side used to bucket a position hold.

        Only perpetual markets in HEDGE mode can hold a long and a short position
        simultaneously, so only in that case do we return a specific side (allowing
        a separate long and short position hold per trading pair). For spot markets
        and perpetual markets in ONEWAY mode there can only be a single net position
        per trading pair, so we return None and let all activity merge into one
        PositionHold (whose net direction is derived from its buy/sell amounts).
        """
        is_perpetual = "_perpetual" in executor_info.connector_name
        if not is_perpetual:
            return None

        market = self.strategy.connectors.get(executor_info.connector_name)
        if not market or not hasattr(market, 'position_mode'):
            return None

        position_mode = market.position_mode
        if hasattr(executor_info.config, "position_action") and position_mode == PositionMode.HEDGE:
            opposite_side = TradeType.BUY if executor_info.config.side == TradeType.SELL else TradeType.SELL
            return opposite_side if executor_info.config.position_action == PositionAction.CLOSE else executor_info.config.side

        # Spot or perpetual ONEWAY: a single net position per trading pair (one side at a time).
        return None

    def _find_existing_position(self, positions: List[PositionHold],
                                executor_info: ExecutorInfo,
                                position_side: Optional[TradeType]) -> Optional[PositionHold]:
        """
        Find an existing position that matches the executor's trading pair and side.
        """
        for position in positions:
            if (getattr(position, "value_in_usdt", False) is not True and
                    position.trading_pair == executor_info.trading_pair and
                    position.connector_name == executor_info.connector_name):

                # If we have a specific position side, match it
                if position_side is not None:
                    if position.side == position_side:
                        return position
                else:
                    # No specific side requirement, return first match
                    return position

        return None

    def store_executor(self, action: StoreExecutorAction):
        """
        Store executor data based on the action details and update cached performance.
        """
        controller_id = action.controller_id
        executor_id = action.executor_id

        executor = next(
            (executor for executor in self.active_executors[controller_id] if executor.config.id == executor_id),
            None)
        if not executor:
            self.logger().error(f"Executor ID {executor_id} not found for controller {controller_id}.")
            return
        if executor.is_active:
            self.logger().error(f"Executor ID {executor_id} is still active.")
            return
        try:
            if executor.executor_info.close_type == CloseType.POSITION_HOLD:
                self._update_positions_from_done_executors()
            MarketsRecorder.get_instance().store_or_update_executor(executor)
            self._update_cached_performance(controller_id, executor.executor_info)
        except Exception as e:
            self.logger().error(f"Error storing executor id {executor_id}: {str(e)}.")
            self.logger().error(f"Executor info: {executor.executor_info} | Config: {executor.config}")
            if executor.executor_info.close_type == CloseType.POSITION_HOLD:
                return

        self.active_executors[controller_id].remove(executor)
        del executor
        # Trigger garbage collection after executor cleanup

    def get_executors_report(self) -> Dict[str, List[ExecutorInfo]]:
        """
        Generate a report of all executors.
        """
        report = {}
        for controller_id, executors_list in self.active_executors.items():
            report[controller_id] = [executor.executor_info for executor in executors_list if executor]
        return report

    def get_positions_report(self) -> Dict[str, List[PositionSummary]]:
        """
        Generate a report of all positions held.
        """
        report = {}
        for controller_id, positions_list in self.positions_held.items():
            positions_summary = []
            for position in positions_list:
                mid_price = self.strategy.market_data_provider.get_price_by_type(
                    position.connector_name, position.trading_pair, PriceType.MidPrice)
                positions_summary.append(position.get_position_summary(mid_price if not mid_price.is_nan() else Decimal("0")))
            report[controller_id] = positions_summary
        return report

    def get_all_reports(self) -> Dict[str, Dict]:
        """
        Generate a unified report containing executors, positions, and performance for all controllers.
        Returns a dictionary with controller_id as key and a dict containing all reports as value.
        """
        # Update any pending position holds from done executors
        self._update_positions_from_done_executors()

        # Generate all reports
        executors_report = self.get_executors_report()
        positions_report = self.get_positions_report()

        # Get all controller IDs
        all_controller_ids = set(list(self.active_executors.keys()) +
                                 list(self.positions_held.keys()) +
                                 list(self.cached_performance.keys()))

        # Use dict comprehension to compile reports for each controller
        return {
            controller_id: {
                "executors": executors_report.get(controller_id, []),
                "positions": positions_report.get(controller_id, []),
                "performance": self.generate_performance_report(controller_id)
            }
            for controller_id in all_controller_ids
        }

    @staticmethod
    def _quote_rate_to_usdt(trading_pair: str) -> Decimal:
        from hummingbot.core.rate_oracle.rate_oracle import RateOracle

        quote = trading_pair.rsplit("-", 1)[-1]
        if quote == "USDT":
            return Decimal("1")
        rate = RateOracle.get_instance().get_fresh_pair_rate(f"{quote}-USDT", 120)
        if rate is None:
            raise ValueError("Quote valuation unavailable")
        return rate

    @staticmethod
    def _refresh_quote_valuation(info: ExecutorInfo):
        data = info.custom_info
        if not ExecutorOrchestrator._is_perp_xemm(info):
            return
        buying, selling = info.config.buying_market, info.config.selling_market
        maker, taker = (buying, selling) if info.config.maker_side == TradeType.BUY else (selling, buying)
        try:
            maker_rate = ExecutorOrchestrator._quote_rate_to_usdt(maker.trading_pair)
            taker_rate = ExecutorOrchestrator._quote_rate_to_usdt(taker.trading_pair)
        except ValueError:
            info.pnl_available = info.fees_available = False
            return
        maker_quote = Decimal(str(data["maker_filled_notional_native"])) * maker_rate
        taker_quote = Decimal(str(data["taker_filled_notional_native"])) * taker_rate
        info.cum_fees_quote = (Decimal(str(data["maker_entry_fee"])) * maker_rate
                               + Decimal(str(data["taker_entry_fee"])) * taker_rate)
        gross = taker_quote - maker_quote
        if info.config.maker_side == TradeType.SELL:
            gross = -gross
        if (Decimal(str(data.get("maker_filled_base", "0"))) <= 0
                or Decimal(str(data.get("taker_filled_base", "0"))) <= 0):
            info.net_pnl_quote = Decimal("0")
        else:
            info.net_pnl_quote = gross - info.cum_fees_quote
        info.net_pnl_pct = info.net_pnl_quote / maker_quote if maker_quote > 0 else Decimal("0")
        info.pnl_available = info.fees_available = True

    def generate_performance_report(self, controller_id: str) -> PerformanceReport:
        pending = getattr(self, "_pending_quote_valuations", {})
        for key, info in list(pending.items()):
            if key[0] != controller_id:
                continue
            if info.close_type == CloseType.POSITION_HOLD:
                pending.pop(key)
                continue
            self._refresh_quote_valuation(info)
            if info.pnl_available and info.fees_available:
                cached = self.cached_performance[controller_id]
                if info.close_type != CloseType.POSITION_HOLD:
                    cached.realized_pnl_quote += info.net_pnl_quote
                    cached.cum_fees_quote += info.cum_fees_quote
                pending.pop(key)
        # Create a new report starting from cached base values
        report = PerformanceReport()
        cached_report = self.cached_performance.get(controller_id, PerformanceReport())

        # Start with cached values (from DB)
        report.realized_pnl_quote = cached_report.realized_pnl_quote
        report.volume_traded = cached_report.volume_traded
        report.cum_fees_quote = cached_report.cum_fees_quote
        report.unvalued_executors = sum(1 for key in pending if key[0] == controller_id)
        report.close_type_counts = cached_report.close_type_counts.copy() if cached_report.close_type_counts else {}

        # Add data from active executors
        active_executors = self.active_executors.get(controller_id, [])
        positions = self.positions_held.get(controller_id, [])

        for executor in active_executors:
            executor_info = executor.executor_info
            included = not executor_info.is_done or executor_info.close_type != CloseType.POSITION_HOLD
            if included:
                self._refresh_quote_valuation(executor_info)
                if not executor_info.pnl_available or not executor_info.fees_available:
                    report.unvalued_executors += 1
                if executor_info.fees_available:
                    report.cum_fees_quote += executor_info.cum_fees_quote
            if not executor_info.is_done:
                if executor_info.pnl_available:
                    report.unrealized_pnl_quote += executor_info.net_pnl_quote
                report.volume_traded += executor_info.filled_amount_quote
            else:
                # For done executors, only add to realized PnL if they're not already in position holds
                # Position holds will be counted separately to avoid double counting
                if executor_info.close_type != CloseType.POSITION_HOLD:
                    if executor_info.pnl_available:
                        report.realized_pnl_quote += executor_info.net_pnl_quote
                    report.volume_traded += executor_info.filled_amount_quote
                if executor_info.close_type:
                    report.close_type_counts[executor_info.close_type] = report.close_type_counts.get(executor_info.close_type, 0) + 1

        # Add data from positions held and collect position summaries
        positions_summary = []
        for position in positions:
            # Skip if the connector/trading pair is not in the current strategy markets
            if (position.connector_name not in self.strategy.markets or
                    position.trading_pair not in self.strategy.markets.get(position.connector_name, set())):
                self.logger().warning(f"Skipping position in performance report for {position.connector_name}.{position.trading_pair} - "
                                      f"not available in current strategy markets")
                continue
            mid_price = self.strategy.market_data_provider.get_price_by_type(
                position.connector_name, position.trading_pair, PriceType.MidPrice)
            position_summary = position.get_position_summary(mid_price if not mid_price.is_nan() else Decimal("0"))

            positions_summary.append(position_summary)
            if getattr(position, "valuation_uncertain", False):
                report.unvalued_executors += 1
                report.volume_available = False
                continue
            try:
                rate = (self._quote_rate_to_usdt(position.trading_pair)
                        if getattr(position, "value_in_usdt", False) is True else Decimal("1"))
            except ValueError:
                report.unvalued_executors += 1
                report.volume_available = False
                continue
            report.realized_pnl_quote += position_summary.realized_pnl_quote * rate
            report.volume_traded += position_summary.volume_traded_quote * rate
            report.unrealized_pnl_quote += position_summary.unrealized_pnl_quote * rate
            report.cum_fees_quote += position_summary.cum_fees_quote * rate

        # Set the positions summary (don't use dynamic attribute)
        report.positions_summary = positions_summary

        report.pnl_available = report.fees_available = report.unvalued_executors == 0
        # Calculate global PNL values
        report.global_pnl_quote = report.unrealized_pnl_quote + report.realized_pnl_quote
        report.global_pnl_pct = (report.global_pnl_quote / report.volume_traded) * 100 if report.volume_traded != 0 else Decimal(0)

        # Calculate individual PNL percentages
        report.unrealized_pnl_pct = (report.unrealized_pnl_quote / report.volume_traded) * 100 if report.volume_traded != 0 else Decimal(0)
        report.realized_pnl_pct = (report.realized_pnl_quote / report.volume_traded) * 100 if report.volume_traded != 0 else Decimal(0)

        return report
