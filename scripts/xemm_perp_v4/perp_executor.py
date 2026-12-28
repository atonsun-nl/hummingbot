"""
XEMM Perp Tiered Scanner v4 — Perpetual XEMM Executor.

Inherits from XEMMExecutor, adds perp-specific order handling,
balance validation, and PnL tracking.
"""

import asyncio
import logging
import time
from decimal import Decimal
from typing import Dict, Optional, Set, Tuple, Union

from hummingbot.connector.connector_base import ConnectorBase
from hummingbot.core.data_type.common import OrderType, PositionAction, PriceType, TradeType
from hummingbot.core.data_type.order_candidate import PerpetualOrderCandidate
from hummingbot.core.event.events import (
    BuyOrderCompletedEvent,
    BuyOrderCreatedEvent,
    MarketOrderFailureEvent,
    OrderCancelledEvent,
    OrderFilledEvent,
    SellOrderCompletedEvent,
    SellOrderCreatedEvent,
)
from hummingbot.strategy_v2.executors.xemm_executor.xemm_executor import XEMMExecutor
from hummingbot.strategy_v2.models.base import RunnableStatus
from hummingbot.strategy_v2.models.executors import CloseType, TrackedOrder

from .execution_math import common_base_amount, quote_to_usdt, scanner_pair


class PerpXEMMExecutor(XEMMExecutor):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._maker_orders: Dict[str, TrackedOrder] = {}
        self._hedge_orders: Dict[str, TrackedOrder] = {}
        self._hedge_requested: Dict[str, Decimal] = {}
        self._hedge_filled_by_order: Dict[str, Decimal] = {}
        self._completed_order_ids: Set[str] = set()
        self._processed_fill_ids: Set[Tuple[str, str]] = set()
        self._cancel_requested_ids: Set[str] = set()
        self._maker_filled_base = Decimal("0")
        self._maker_filled_quote = Decimal("0")
        self._taker_filled_base = Decimal("0")
        self._taker_filled_quote = Decimal("0")
        self._maker_fees_quote = Decimal("0")
        self._taker_fees_quote = Decimal("0")
        self._unhedged_base = Decimal("0")
        self._released_hedge_orders = set()
        self._partial_hedge_failures = 0
        self._maker_target_complete = False
        self._margin_entry_failed = False
        self._entry_profit_target = self.config.target_profitability
        self._pending_order_failures = {}
        self._uncertain_order_ids = set()
        self._confirmed_zero_fill_rejections = set()
        self._risk_exit_requested = False
        self._risk_exit_reconcile_ts = {}

    @classmethod
    def logger(cls):
        if cls._logger is None:
            cls._logger = logging.getLogger("hummingbot.strategy.strategy_v2_base")
        return cls._logger

    @property
    def filled_amount_quote(self) -> Decimal:
        return self._maker_filled_quote

    @property
    def maker_average_fill_price(self) -> Decimal:
        return (
            self._maker_filled_quote / self._maker_filled_base
            if self._maker_filled_base > 0 else Decimal("0")
        )

    @property
    def taker_average_fill_price(self) -> Decimal:
        return (
            self._taker_filled_quote / self._taker_filled_base
            if self._taker_filled_base > 0 else Decimal("0")
        )

    def _strategy_config(self):
        return getattr(self._strategy, "config", None)

    @staticmethod
    def _fill_fee_quote(event: OrderFilledEvent) -> Decimal:
        fee = getattr(event, "trade_fee", None)
        if fee is None:
            return Decimal("0")
        quote = event.trading_pair.split("-")[-1]
        try:
            return Decimal(str(fee.fee_amount_in_token(
                trading_pair=event.trading_pair,
                price=event.price,
                order_amount=event.amount,
                token=quote,
            )))
        except Exception:
            total = Decimal("0")
            for flat in getattr(fee, "flat_fees", None) or []:
                if flat.token == quote:
                    total += Decimal(str(flat.amount))
            total += Decimal(str(getattr(fee, "percent", 0) or 0)) * event.price * event.amount
            return total

    async def validate_sufficient_balance(self):
        mid_price = self.get_price(
            self.maker_connector, self.maker_trading_pair, price_type=PriceType.MidPrice
        )
        maker_leverage = self._get_leverage(self.maker_connector, self.maker_trading_pair)
        taker_leverage = self._get_leverage(self.taker_connector, self.taker_trading_pair)

        maker_candidate = PerpetualOrderCandidate(
            trading_pair=self.maker_trading_pair,
            is_maker=True,
            order_type=OrderType.LIMIT_MAKER,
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
            price=(mid_price if self.maker_trading_pair == self.taker_trading_pair else self.get_price(
                self.taker_connector, self.taker_trading_pair, price_type=PriceType.MidPrice)),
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

    async def update_prices_and_tx_costs(self):
        strategy_config = self._strategy_config()
        rates = self._strategy._spread_engine.fee_rates(self.maker_connector, self.maker_trading_pair)
        taker_rates = self._strategy._spread_engine.fee_rates(self.taker_connector, self.taker_trading_pair)
        pair = scanner_pair(self.maker_connector, self.maker_trading_pair)
        if rates is None or taker_rates is None or not self._strategy._spread_engine.books_fresh(pair):
            self.early_stop(keep_position=True)
            return
        try:
            maker_rate = quote_to_usdt(self.maker_connector, self.maker_trading_pair)
            taker_rate = quote_to_usdt(self.taker_connector, self.taker_trading_pair)
        except ValueError:
            self.early_stop(keep_position=True)
            return
        reference = self.get_price(self.maker_connector, self.maker_trading_pair, PriceType.MidPrice)
        goal = max(self._entry_profit_target, strategy_config.min_close_profit_pct,
                   strategy_config.min_close_profit_quote / (self.config.order_amount * reference * maker_rate))
        # Native XEMM subtracts entry fees itself. Its target must also retain
        # both taker exit fees and all three execution reserves.
        floor = goal + rates[1] + taker_rates[1] + 3 * strategy_config.slippage_buffer_pct
        self.config.target_profitability = max(self.config.target_profitability, floor)
        self.config.min_profitability = max(self.config.min_profitability, floor)
        self.config.max_profitability = max(self.config.max_profitability, floor + Decimal("0.003"))
        await super().update_prices_and_tx_costs()
        self._maker_target_price *= taker_rate / maker_rate
        self._clamp_maker_price_to_own_book()

    async def control_task(self):
        await self._reconcile_uncertain_orders()
        if self._uncertain_order_ids:
            return
        # A readiness failure may move RUNNING to SHUTTING_DOWN inside update.
        if self.status == RunnableStatus.RUNNING:
            await self.update_prices_and_tx_costs()
            if self.status == RunnableStatus.RUNNING:
                await self.control_maker_order()
        elif self.status == RunnableStatus.SHUTTING_DOWN:
            await self.control_shutdown_process()

    def _clamp_maker_price_to_own_book(self):
        """Keep the maker quote passive.

        The base formula derives the maker price from the taker book alone, so
        whenever the cross-venue basis exceeds target_profitability + tx_cost the
        price lands inside our own book and the "maker" order crosses, paying
        taker fees on what should have been the cheap leg. Clamping to our own
        best bid/ask only ever improves our fill price; it trades fill
        probability for never crossing.
        """
        try:
            if self.maker_order_side == TradeType.BUY:
                best_bid = self.get_price(
                    self.maker_connector, self.maker_trading_pair, price_type=PriceType.BestBid
                )
                crosses = best_bid and best_bid > 0 and self._maker_target_price > best_bid
                capped = best_bid
            else:
                best_ask = self.get_price(
                    self.maker_connector, self.maker_trading_pair, price_type=PriceType.BestAsk
                )
                crosses = best_ask and best_ask > 0 and self._maker_target_price < best_ask
                capped = best_ask
            if crosses:
                self.logger().info(
                    f"[PerpXEMM] {self.maker_trading_pair} maker {self.maker_order_side.name} "
                    f"{self._maker_target_price} would cross own book; clamped to {capped}."
                )
                self._maker_target_price = capped
        except Exception as ex:
            self.logger().warning(f"[PerpXEMM] Could not clamp maker price: {ex}")

    async def get_tx_cost_in_asset(
        self,
        exchange: str,
        trading_pair: str,
        is_buy: bool,
        order_amount: Decimal,
        asset: str,
        order_type: OrderType = OrderType.MARKET,
    ):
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

        is_maker = order_type.is_limit_type() and exchange == self.maker_connector
        rates = self._strategy._spread_engine.fee_rates(exchange, trading_pair)
        if rates is not None:
            return rates[0 if is_maker else 1] * order_amount
        if self._strategy_config().require_account_fees:
            raise ValueError("Authenticated fees unavailable")

        fee = connector.get_fee(
            base_currency=asset,
            quote_currency=trading_pair.split("-")[1],
            order_type=order_type,
            order_side=TradeType.BUY if is_buy else TradeType.SELL,
            position_action=PositionAction.OPEN,
            amount=order_amount,
            price=self._taker_result_price,
            is_maker=is_maker,
        )
        return fee.fee_amount_in_token(
            trading_pair=trading_pair,
            price=self._taker_result_price,
            order_amount=order_amount,
            token=asset,
        )

    def _maker_child_amount(self) -> Decimal:
        remaining = max(Decimal("0"), self.config.order_amount - self._maker_filled_base)
        if remaining == 0:
            return remaining
        strategy_config = self._strategy_config()
        price = self._maker_target_price if self._maker_target_price > 0 else Decimal("1")
        min_quote = Decimal(str(getattr(strategy_config, "maker_slice_min_notional_quote", "10")))
        max_quote = Decimal(str(getattr(strategy_config, "maker_slice_max_notional_quote", "50")))
        cap = Decimal(str(strategy_config.cycle_notional_cap_quote))
        depth_fraction = Decimal(str(getattr(strategy_config, "taker_top_volume_fraction", "0.35")))
        try:
            maker_rate = quote_to_usdt(self.maker_connector, self.maker_trading_pair)
            taker_rate = quote_to_usdt(self.taker_connector, self.taker_trading_pair)
            maker_usdt = price * maker_rate
            child = min(remaining, max_quote / maker_usdt,
                        max(Decimal("0"), cap - self._maker_filled_quote * maker_rate) / maker_usdt)
            taker_price = self.get_price(self.taker_connector, self.taker_trading_pair,
                                         PriceType.BestAsk if self.taker_order_side == TradeType.BUY else PriceType.BestBid)
            if not taker_price.is_finite() or taker_price <= 0:
                return Decimal("0")
            # Reserve outstanding hedges and the maker fills not yet submitted to the hedge venue.
            hedge_reserved = sum((max(Decimal("0"), requested - self._hedge_filled_by_order.get(oid, Decimal("0")))
                                  for oid, requested in self._hedge_requested.items()
                                  if oid not in self._completed_order_ids), Decimal("0"))
            taker_usdt = taker_price * taker_rate
            taker_left = cap - self._taker_filled_quote * taker_rate - (hedge_reserved + self._unhedged_base) * taker_usdt
            child = min(child, max(Decimal("0"), taker_left) / taker_usdt)
            order_book = self.connectors[self.taker_connector].get_order_book(self.taker_trading_pair)
            entries = order_book.ask_entries() if self.taker_order_side == TradeType.BUY else order_book.bid_entries()
            top_amount = Decimal(str(next(entries).amount))
            depth_child = top_amount * depth_fraction
            child = min(child, depth_child)
        except Exception:
            return Decimal("0")
        child = min(child, remaining)
        child = self.connectors[self.taker_connector].quantize_order_amount(
            self.taker_trading_pair, child
        )
        child = self.connectors[self.maker_connector].quantize_order_amount(
            self.maker_trading_pair, child
        )
        try:
            maker_rule = self.get_trading_rules(self.maker_connector, self.maker_trading_pair)
            taker_rule = self.get_trading_rules(self.taker_connector, self.taker_trading_pair)
            child = common_base_amount(child, (maker_rule.min_base_amount_increment,
                                               taker_rule.min_base_amount_increment))
            minimum = max(
                Decimal(str(maker_rule.min_order_size or "0")),
                Decimal(str(taker_rule.min_order_size or "0")),
                Decimal(str(maker_rule.min_notional_size or "0")) / price,
                Decimal(str(taker_rule.min_notional_size or "0")) / taker_price,
            )
            if child < minimum or child * maker_usdt < min_quote:
                return Decimal("0")
        except Exception:
            self.logger().exception("[PerpXEMM] Maker child sizing unavailable")
            return Decimal("0")
        return child

    async def create_maker_order(self):
        if (getattr(self._strategy, "_is_stop_triggered", False)
                or getattr(self, "_margin_entry_failed", False) or self._risk_exit_requested):
            self.early_stop()
            return
        pair = scanner_pair(self.maker_connector, self.maker_trading_pair)
        supported = [(cn, connector) for cn, connector in self.connectors.items()
                     if callable(getattr(type(connector), "entry_account_clear", None))]
        if self._unhedged_base > 0:
            if self._entry_orders_terminal():
                self._maker_target_complete = True
                self._status = RunnableStatus.SHUTTING_DOWN
                await self.control_shutdown_process()
            return
        if getattr(self._strategy._hedge_manager, "accounting_blocks_entry", False) is True:
            return
        if supported:
            if not self._entry_orders_terminal():
                return
            expected = {
                self.maker_connector: self._maker_filled_base * (1 if self.maker_order_side == TradeType.BUY else -1),
                self.taker_connector: self._taker_filled_base * (1 if self.taker_order_side == TradeType.BUY else -1),
            }
            sessions = tuple(connector.private_connection_id for _, connector in supported)
            if not await self._strategy._check_entry_accounts(pair, supported, expected):
                return
            await self.update_prices_and_tx_costs()
            if self.status != RunnableStatus.RUNNING or getattr(self._strategy, "_is_stop_triggered", False):
                return
            if (sessions != tuple(connector.private_connection_id for _, connector in supported)
                    or any(session is None or not connector.ready
                           for session, (_, connector) in zip(sessions, supported))):
                return
            if getattr(self._strategy._hedge_manager, "accounting_blocks_entry", False) is True:
                return
        if (not self._strategy._spread_engine.books_fresh(pair)
                or self._strategy._spread_engine.fee_rates(self.maker_connector, self.maker_trading_pair) is None
                or self._strategy._spread_engine.fee_rates(self.taker_connector, self.taker_trading_pair) is None):
            self.early_stop(keep_position=True)
            return
        amount = self._maker_child_amount()
        if amount <= 0:
            self._maker_target_complete = self._maker_filled_base > 0
            if self._maker_target_complete:
                self._status = RunnableStatus.SHUTTING_DOWN
            else:
                self.close_type = CloseType.FAILED
                self.stop()
            return
        order_id = self.place_order(
            connector_name=self.maker_connector,
            trading_pair=self.maker_trading_pair,
            order_type=OrderType.LIMIT_MAKER,
            side=self.maker_order_side,
            amount=amount,
            position_action=PositionAction.OPEN,
            price=self._maker_target_price,
        )
        self.maker_order = TrackedOrder(order_id=order_id)
        self._maker_orders[order_id] = self.maker_order
        self.logger().info(
            f"[PerpXEMM] Maker {self.maker_order_side.name} {self.maker_trading_pair} "
            f"{amount} @ {self._maker_target_price} PostOnly on {self.maker_connector} (id={order_id})."
        )

    def _minimum_hedge_amount(self, price: Decimal) -> Decimal:
        try:
            rule = self.get_trading_rules(self.taker_connector, self.taker_trading_pair)
            minimum = Decimal(str(rule.min_order_size or "0"))
            min_notional = Decimal(str(rule.min_notional_size or "0"))
            if price > 0 and min_notional > 0:
                minimum = max(minimum, min_notional / price)
            return minimum
        except Exception:
            return Decimal("0")

    def _flush_partial_hedge(self, force: bool = False) -> Optional[str]:
        if getattr(self, "_margin_entry_failed", False) or getattr(self, "_risk_exit_requested", False):
            return None
        if (getattr(self._strategy, "_is_stop_triggered", False)
                and getattr(self._strategy_config(), "flatten_on_stop", True)):
            return None
        if self._uncertain_order_ids or self._pending_order_failures or self._unhedged_base <= 0:
            return None
        reference_price = self.get_price(
            self.taker_connector,
            self.taker_trading_pair,
            PriceType.BestAsk if self.taker_order_side == TradeType.BUY else PriceType.BestBid,
        )
        amount = self.connectors[self.taker_connector].quantize_order_amount(
            self.taker_trading_pair, self._unhedged_base
        )
        if amount <= 0 or amount < self._minimum_hedge_amount(reference_price):
            return None
        order_id = self.place_taker_order(amount, reference_price)
        self._unhedged_base = max(Decimal("0"), self._unhedged_base - amount)
        return order_id

    def place_taker_order(
        self, amount: Optional[Decimal] = None, reference_price: Optional[Decimal] = None
    ) -> str:
        amount = amount if amount is not None else self.config.order_amount
        if reference_price is None:
            reference_price = self.get_price(
                self.taker_connector,
                self.taker_trading_pair,
                PriceType.BestAsk if self.taker_order_side == TradeType.BUY else PriceType.BestBid,
            )
        taker_order_id = self.place_order(
            connector_name=self.taker_connector,
            trading_pair=self.taker_trading_pair,
            order_type=OrderType.MARKET,
            side=self.taker_order_side,
            amount=amount,
            position_action=PositionAction.OPEN,
            price=reference_price,
        )
        self.taker_order = TrackedOrder(order_id=taker_order_id)
        self._hedge_orders[taker_order_id] = self.taker_order
        self._hedge_requested[taker_order_id] = amount
        self._hedge_filled_by_order[taker_order_id] = Decimal("0")
        self.logger().info(
            f"[PerpXEMM] Partial hedge {self.taker_order_side.name} {amount} {self.taker_trading_pair} "
            f"MKT on {self.taker_connector} (id={taker_order_id})."
        )
        return taker_order_id

    def process_order_created_event(
        self,
        event_tag: int,
        market: ConnectorBase,
        event: Union[BuyOrderCreatedEvent, SellOrderCreatedEvent],
    ):
        tracked = self._maker_orders.get(event.order_id)
        connector_name = self.maker_connector
        if tracked is None:
            tracked = self._hedge_orders.get(event.order_id)
            connector_name = self.taker_connector
        if tracked is not None:
            tracked.order = self.get_in_flight_order(connector_name, event.order_id)

    def process_order_canceled_event(
        self, event_tag: int, market: ConnectorBase, event: OrderCancelledEvent
    ):
        if event.order_id not in self._maker_orders and event.order_id not in self._hedge_orders:
            return
        if event.order_id in self._hedge_orders and event.order_id not in self._uncertain_order_ids:
            self._release_hedge_residual(event.order_id)
        self._completed_order_ids.add(event.order_id)
        self._cancel_requested_ids.discard(event.order_id)
        if self.maker_order and self.maker_order.order_id == event.order_id:
            self.maker_order = None

    def process_order_filled_event(
        self, event_tag: int, market: ConnectorBase, event: OrderFilledEvent
    ):
        self._confirmed_zero_fill_rejections.discard(event.order_id)
        fill_ref = event.exchange_trade_id or (
            f"{event.timestamp}:{event.price}:{event.amount}:{event.trade_type.name}"
        )
        fill_key = (event.order_id, fill_ref)
        if fill_key in self._processed_fill_ids:
            return
        self._processed_fill_ids.add(fill_key)

        amount = Decimal(str(event.amount))
        quote = amount * Decimal(str(event.price))
        fee_quote = self._fill_fee_quote(event)
        if event.order_id in self._maker_orders:
            self._maker_filled_base += amount
            self._maker_filled_quote += quote
            self._maker_fees_quote += fee_quote
            self._unhedged_base += amount
            self.logger().info(
                f"[PerpXEMM] Maker partial fill {amount} {event.trading_pair}; "
                f"unhedged={self._unhedged_base}."
            )
            if bool(getattr(self._strategy_config(), "partial_fill_hedge_enabled", True)):
                self._flush_partial_hedge()
        elif event.order_id in self._hedge_orders:
            self._taker_filled_base += amount
            self._taker_filled_quote += quote
            self._taker_fees_quote += fee_quote
            self._hedge_filled_by_order[event.order_id] = (
                self._hedge_filled_by_order.get(event.order_id, Decimal("0")) + amount
            )
            if event.order_id in self._released_hedge_orders:
                self._unhedged_base = max(Decimal("0"), self._unhedged_base - amount)

    def _release_hedge_residual(self, order_id) -> Decimal:
        if order_id in self._released_hedge_orders:
            return Decimal("0")
        self._released_hedge_orders.add(order_id)
        requested = self._hedge_requested.get(order_id, Decimal("0"))
        filled = self._hedge_filled_by_order.get(order_id, Decimal("0"))
        residual = max(Decimal("0"), requested - filled)
        self._unhedged_base += residual
        return residual

    def process_order_completed_event(
        self,
        event_tag: int,
        market: ConnectorBase,
        event: Union[BuyOrderCompletedEvent, SellOrderCompletedEvent],
    ):
        self._completed_order_ids.add(event.order_id)
        if event.order_id in self._maker_orders:
            self._flush_partial_hedge(force=True)
            remaining = max(Decimal("0"), self.config.order_amount - self._maker_filled_base)
            try:
                increment = self.get_trading_rules(
                    self.maker_connector, self.maker_trading_pair
                ).min_base_amount_increment
            except Exception:
                increment = Decimal("0")
            if remaining <= Decimal(str(increment or "0")):
                self._maker_target_complete = True
                self._status = RunnableStatus.SHUTTING_DOWN
            elif self.maker_order and self.maker_order.order_id == event.order_id:
                self.maker_order = None
        elif event.order_id in self._hedge_orders:
            self.logger().info(f"[PerpXEMM] Partial hedge {event.order_id} completed.")

    def process_order_failed_event(self, _, market, event: MarketOrderFailureEvent):
        if (event.order_id in self._completed_order_ids
                or event.order_id not in self._maker_orders and event.order_id not in self._hedge_orders):
            return
        self._pending_order_failures[event.order_id] = (_, market, event)
        asyncio.get_running_loop().call_soon(self._classify_order_failure, event.order_id)

    def _classify_order_failure(self, order_id):
        args = self._pending_order_failures.pop(order_id, None)
        if args is None:
            return
        cn = self.maker_connector if order_id in self._maker_orders else self.taker_connector
        tracker = self.connectors[cn]._order_tracker
        child = self._maker_orders.get(order_id) or self._hedge_orders.get(order_id)
        tracked = tracker.all_fillable_orders.get(order_id) or child.order
        if tracked is not None:
            child.order = tracked
        event = args[2]
        rejection = (getattr(event, "failure_stage", None) == "rejected"
                     and getattr(event, "exchange", None) == self.connectors[cn].name)
        local_validation = getattr(event, "failure_stage", None) == "validation"
        if ((rejection or local_validation) and tracked is not None and order_id not in tracker.lost_orders
                and tracked.is_failure and tracked.executed_amount_base == 0 and not tracked.order_fills):
            if tracked.exchange_order_id in (None, ""):
                self._confirmed_zero_fill_rejections.add(order_id)
            self._process_confirmed_order_failure(*args)
            return
        self._uncertain_order_ids.add(order_id)
        if order_id in tracker.lost_orders:
            self._strategy._hedge_manager.entry_halt_reason = "entry_order_status_uncertain"
            self.request_risk_exit()
            return
        if self.maker_order and self.maker_order.order_id != order_id:
            self.early_stop(keep_position=True)

    async def _reconcile_uncertain_orders(self):
        if not self._uncertain_order_ids:
            return
        for oid in list(self._uncertain_order_ids):
            if time.monotonic() - self._risk_exit_reconcile_ts.get(oid, -float("inf")) < 3:
                continue
            cn = self.maker_connector if oid in self._maker_orders else self.taker_connector
            tracker = self.connectors[cn]._order_tracker
            child = self._maker_orders.get(oid) or self._hedge_orders[oid]
            tracked = tracker.all_fillable_orders.get(oid) or child.order
            if tracked is None:
                continue
            self._risk_exit_reconcile_ts[oid] = time.monotonic()
            if not await self._strategy._reconcile_native_order(cn, tracked):
                if oid in self._maker_orders and tracked.current_state.name in ("OPEN", "PARTIALLY_FILLED"):
                    self._strategy.cancel(cn, self.maker_trading_pair, oid)
                continue
            try:
                await asyncio.wait_for(self.connectors[cn]._update_positions(), timeout=3)
            except Exception:
                self.logger().warning(f"[PerpXEMM] Position refresh pending for {oid}", exc_info=True)
                continue
            self._resolve_uncertain_order(oid)
        self._flush_partial_hedge(force=True)

    def _resolve_uncertain_order(self, oid):
        if oid not in self._uncertain_order_ids:
            return
        self._pending_order_failures.pop(oid, None)
        self._uncertain_order_ids.remove(oid)
        self._completed_order_ids.add(oid)
        if oid in self._hedge_orders:
            residual = self._release_hedge_residual(oid)
            if residual > 0:
                self._partial_hedge_failures += 1
                if self._partial_hedge_failures > int(self._strategy_config().max_partial_hedge_retries):
                    self.request_risk_exit()
        elif self.maker_order and self.maker_order.order_id == oid:
            self.maker_order = None

    def is_confirmed_zero_fill_rejection(self, order_id):
        if (order_id not in self._confirmed_zero_fill_rejections or order_id in self._pending_order_failures
                or order_id in self._uncertain_order_ids):
            return False
        cn = self.maker_connector if order_id in self._maker_orders else self.taker_connector
        tracker = self.connectors[cn]._order_tracker
        child = self._maker_orders.get(order_id) or self._hedge_orders.get(order_id)
        tracked = tracker.all_fillable_orders.get(order_id) or child.order
        return (order_id not in tracker.lost_orders and (tracked is None or (
            tracked.is_failure and tracked.exchange_order_id in (None, "")
            and tracked.executed_amount_base == 0 and not tracked.order_fills)))

    def _process_confirmed_order_failure(self, _, market, event):
        err_msg = getattr(event, "error_message", "") or ""
        code = str(getattr(event, "error_code", ""))
        insufficient_margin = code in ("110007", "-2019", "-2027")
        if insufficient_margin:
            self._margin_entry_failed = True
            self._completed_order_ids.add(event.order_id)
            self.close_type = CloseType.INSUFFICIENT_BALANCE
            if event.order_id in self._hedge_orders:
                self._release_hedge_residual(event.order_id)
            # Cancel the resting child and hand actual residuals to HedgeManager.
            # Repeating OPEN orders cannot repair an exhausted margin balance.
            for oid, tracked in self._maker_orders.items():
                if oid not in self._completed_order_ids and not tracked.is_done:
                    self._strategy.cancel(self.maker_connector, self.maker_trading_pair, oid)
            self._maker_target_complete = True
            self._status = RunnableStatus.SHUTTING_DOWN
            return
        is_margin_error = code == "330005"

        if event.order_id in self._hedge_orders:
            self._completed_order_ids.add(event.order_id)
            self._release_hedge_residual(event.order_id)
            self._partial_hedge_failures += 1
            retry_cap = int(getattr(self._strategy_config(), "max_partial_hedge_retries", 3))
            if self._partial_hedge_failures <= retry_cap:
                self.logger().warning(
                    f"[PerpXEMM] Hedge {event.order_id} failed; retrying residual "
                    f"{self._unhedged_base} ({self._partial_hedge_failures}/{retry_cap})."
                )
                self._flush_partial_hedge(force=True)
            else:
                self.close_type = CloseType.POSITION_HOLD
                self.logger().critical(
                    f"[PerpXEMM] Partial hedge retry cap reached; residual "
                    f"{self._unhedged_base} requires position recovery."
                )
                self.stop()
            return

        if is_margin_error:
            self._completed_order_ids.add(event.order_id)
            self._maker_target_complete = self._maker_filled_base > 0
            self.logger().error(
                f"[PerpXEMM] Order {event.order_id} failed with margin mode error: "
                f"{err_msg}."
            )
            if self._maker_filled_base > 0:
                self._flush_partial_hedge(force=True)
                self._status = RunnableStatus.SHUTTING_DOWN
            else:
                self.close_type = CloseType.FAILED
                self.stop()
            return

        if event.order_id in self._maker_orders:
            self._completed_order_ids.add(event.order_id)
            self._cancel_requested_ids.discard(event.order_id)
            if self.maker_order and self.maker_order.order_id == event.order_id:
                self.maker_order = None
            if getattr(event, "failure_stage", None) == "validation":
                self.early_stop(keep_position=True)
            return
        super().process_order_failed_event(_, market, event)

    async def get_quote_asset_conversion_rate(self):
        return (quote_to_usdt(self.taker_connector, self.taker_trading_pair)
                / quote_to_usdt(self.maker_connector, self.maker_trading_pair))

    async def control_update_maker_order(self):
        if not self._strategy._spread_engine.books_fresh(scanner_pair(self.maker_connector, self.maker_trading_pair)):
            self.early_stop(keep_position=True)
            return
        try:
            conversion = await self.get_quote_asset_conversion_rate()
        except ValueError:
            self.early_stop(keep_position=True)
            return
        if self.maker_order and self.maker_order.order:
            maker_price = self.maker_order.order.price
            normalized_taker = self._taker_result_price * conversion
            self._current_trade_profitability = (
                (normalized_taker - maker_price) / maker_price if self.maker_order_side == TradeType.BUY
                else (maker_price - normalized_taker) / maker_price)
        outside = (
            self._current_trade_profitability - self._tx_cost_pct < self.config.min_profitability
            or self._current_trade_profitability - self._tx_cost_pct > self.config.max_profitability
        )
        if outside and self.maker_order.order_id not in self._cancel_requested_ids:
            self._cancel_requested_ids.add(self.maker_order.order_id)
            self.logger().info(
                f"[PerpXEMM] Cancelling maker {self.maker_order.order_id}; "
                "waiting for the terminal event before replacement."
            )
            self._strategy.cancel(
                self.maker_connector, self.maker_trading_pair, self.maker_order.order_id
            )

    def early_stop(self, keep_position: bool = False):
        has_live_maker = (
            self.maker_order is not None
            and self.maker_order.order_id not in self._completed_order_ids
        )
        if has_live_maker:
            self._cancel_requested_ids.add(self.maker_order.order_id)
            self._strategy.cancel(
                self.maker_connector, self.maker_trading_pair, self.maker_order.order_id
            )
        if self._maker_filled_base > 0 or has_live_maker:
            self._maker_target_complete = True
            self._flush_partial_hedge(force=True)
            self.close_type = CloseType.POSITION_HOLD if keep_position else CloseType.EARLY_STOP
            self._status = RunnableStatus.SHUTTING_DOWN
        else:
            self.close_type = CloseType.POSITION_HOLD if keep_position else CloseType.EARLY_STOP
            self.stop()

    def request_risk_exit(self):
        """Stop adding exposure; hand off only after all entry children are terminal."""
        self._risk_exit_requested = True
        self._maker_target_complete = True
        self.close_type = CloseType.POSITION_HOLD
        self._status = RunnableStatus.SHUTTING_DOWN
        for cn, pair, orders in ((self.maker_connector, self.maker_trading_pair, self._maker_orders),
                                 (self.taker_connector, self.taker_trading_pair, self._hedge_orders)):
            tracker = self.connectors[cn]._order_tracker
            for oid, child in orders.items():
                if self.is_confirmed_zero_fill_rejection(oid):
                    continue
                tracked = tracker.all_fillable_orders.get(oid) or child.order
                if tracked is not None and (not tracked.is_done or oid in tracker.lost_orders):
                    if oid not in self._cancel_requested_ids:
                        self._strategy.cancel(cn, pair, oid)
                        self._cancel_requested_ids.add(oid)

    def _entry_orders_terminal(self):
        if self._pending_order_failures:
            return False
        if self._uncertain_order_ids:
            return False
        for cn, orders in ((self.maker_connector, self._maker_orders), (self.taker_connector, self._hedge_orders)):
            tracker = self.connectors[cn]._order_tracker
            for oid, child in orders.items():
                tracked = tracker.all_fillable_orders.get(oid) or child.order
                if oid in tracker.lost_orders:
                    return False
                if tracked is not None and not tracked.is_done:
                    return False
                if tracked is None and oid not in self._completed_order_ids:
                    return False
        return True

    async def control_shutdown_process(self):
        if self._pending_order_failures:
            return
        if self._risk_exit_requested:
            self.request_risk_exit()
            for cn, orders in ((self.maker_connector, self._maker_orders), (self.taker_connector, self._hedge_orders)):
                tracker = self.connectors[cn]._order_tracker
                for oid, child in orders.items():
                    if self.is_confirmed_zero_fill_rejection(oid):
                        continue
                    tracked = tracker.all_fillable_orders.get(oid) or child.order
                    if tracked is not None and time.monotonic() - self._risk_exit_reconcile_ts.get(oid, 0) >= 3:
                        self._risk_exit_reconcile_ts[oid] = time.monotonic()
                        await self._strategy._reconcile_native_order(cn, tracked)
                        self._cancel_requested_ids.discard(oid)
            if self._entry_orders_terminal():
                self.stop()
            return
        if getattr(self, "_margin_entry_failed", False):
            if self._entry_orders_terminal():
                self.stop()
            return
        self._flush_partial_hedge(force=True)
        hedge_terminal = all(
            order_id in self._completed_order_ids or tracked.is_done
            for order_id, tracked in self._hedge_orders.items()
        )
        maker_terminal = all(
            order_id in self._completed_order_ids or tracked.is_done
            for order_id, tracked in self._maker_orders.items()
        )
        maker_terminal = maker_terminal and self._entry_orders_terminal()
        tolerance = Decimal("0")
        try:
            tolerance = Decimal(str(self.get_trading_rules(
                self.taker_connector, self.taker_trading_pair
            ).min_base_amount_increment or "0"))
        except Exception:
            pass
        fully_hedged = self._taker_filled_base + tolerance >= self._maker_filled_base
        if maker_terminal and hedge_terminal and not fully_hedged and self._unhedged_base > 0:
            reference = self.get_price(self.taker_connector, self.taker_trading_pair,
                                       PriceType.BestAsk if self.taker_order_side == TradeType.BUY else PriceType.BestBid)
            quantity = self.connectors[self.taker_connector].quantize_order_amount(
                self.taker_trading_pair, self._unhedged_base)
            if quantity <= 0 or quantity < self._minimum_hedge_amount(reference):
                self.close_type = CloseType.POSITION_HOLD
                self._maker_target_complete = True
                self.stop()
                return
        if (getattr(self._strategy, "_is_stop_triggered", False)
                and getattr(self._strategy_config(), "flatten_on_stop", True)
                and maker_terminal and hedge_terminal):
            # Shutdown flatten owns the executed positions. No new OPEN hedge
            # may race that close, including a late maker fill after cancel.
            self.close_type = CloseType.EARLY_STOP
            self.stop()
            return
        if self._maker_target_complete and maker_terminal and hedge_terminal and fully_hedged:
            if self.close_type not in (CloseType.EARLY_STOP, CloseType.POSITION_HOLD):
                self.close_type = CloseType.COMPLETED
            self.logger().info(
                f"[PerpXEMM] Entry fully hedged: maker={self._maker_filled_base}, "
                f"taker={self._taker_filled_base}."
            )
            self.stop()
        else:
            self.logger().debug(
                f"[PerpXEMM] Waiting for partial hedges: maker={self._maker_filled_base}, "
                f"taker={self._taker_filled_base}, unhedged={self._unhedged_base}."
            )

    def get_custom_info(self) -> Dict:
        info = super().get_custom_info()
        maker_rate, taker_rate = self._reporting_quote_rates()
        maker_notional = self._maker_filled_quote * maker_rate
        taker_notional = self._taker_filled_quote * taker_rate
        gross = (
            taker_notional - maker_notional
            if self.maker_order_side == TradeType.BUY
            else maker_notional - taker_notional
        )
        fees = self._maker_fees_quote * maker_rate + self._taker_fees_quote * taker_rate
        basis = maker_notional if self._maker_filled_quote else Decimal("1")
        info.update({
            "maker_avg_fill_price": self.maker_average_fill_price,
            "taker_avg_fill_price": self.taker_average_fill_price,
            "maker_filled_base": self._maker_filled_base,
            "taker_filled_base": self._taker_filled_base,
            "hedged_amount_base": min(self._maker_filled_base, self._taker_filled_base),
            "entry_fee_quote": fees,
            "maker_filled_notional_usdt": maker_notional,
            "maker_filled_notional_native": self._maker_filled_quote,
            "taker_filled_notional_native": self._taker_filled_quote,
            "maker_entry_fee": self._maker_fees_quote,
            "taker_entry_fee": self._taker_fees_quote,
            "entry_gross_pnl_quote": gross,
            "entry_net_pnl_quote": gross - fees if self._maker_filled_base and self._taker_filled_base else Decimal("0"),
            "realized_entry_spread_pct": gross / basis if self._maker_filled_base else Decimal("0"),
            "realized_entry_net_pct": (gross - fees) / basis if self._maker_filled_base else Decimal("0"),
            "maker_order_ids": list(self._maker_orders),
            "taker_order_ids": list(self._hedge_orders),
        })
        return info

    def _reporting_quote_rates(self):
        rates = []
        for connector, pair in ((self.maker_connector, self.maker_trading_pair),
                                (self.taker_connector, self.taker_trading_pair)):
            try:
                rates.append(quote_to_usdt(connector, pair))
            except ValueError:
                rates.append(Decimal("NaN"))
        return tuple(rates)

    def get_cum_fees_quote(self) -> Decimal:
        maker_rate, taker_rate = self._reporting_quote_rates()
        return self._maker_fees_quote * maker_rate + self._taker_fees_quote * taker_rate

    def get_net_pnl_quote(self) -> Decimal:
        if self._maker_filled_base <= 0 or self._taker_filled_base <= 0:
            return Decimal("0")
        maker_rate, taker_rate = self._reporting_quote_rates()
        gross = self._taker_filled_quote * taker_rate - self._maker_filled_quote * maker_rate
        if self.maker_order_side == TradeType.SELL:
            gross = -gross
        return gross - self.get_cum_fees_quote()

    def get_net_pnl_pct(self) -> Decimal:
        maker_rate, _ = self._reporting_quote_rates()
        notional = self._maker_filled_quote * maker_rate
        if not notional.is_finite():
            return Decimal("NaN")
        return self.get_net_pnl_quote() / notional if notional > 0 else Decimal("0")
