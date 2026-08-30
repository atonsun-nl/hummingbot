"""
XEMM Perp Tiered Scanner v3 — Perpetual XEMM Executor.

Inherits from XEMMExecutor, adds perp-specific order handling,
balance validation, and PnL tracking.
"""

import logging
from decimal import Decimal
from typing import Dict

from hummingbot.core.data_type.common import (
    OrderType,
    PositionAction,
    PriceType,
    TradeType,
)
from hummingbot.core.data_type.order_candidate import PerpetualOrderCandidate
from hummingbot.strategy_v2.executors.xemm_executor.xemm_executor import XEMMExecutor
from hummingbot.strategy_v2.models.executors import CloseType, TrackedOrder


class PerpXEMMExecutor(XEMMExecutor):

    @classmethod
    def logger(cls):
        if cls._logger is None:
            cls._logger = logging.getLogger("hummingbot.strategy.strategy_v2_base")
        return cls._logger

    @property
    def filled_amount_quote(self) -> Decimal:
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

    async def update_prices_and_tx_costs(self):
        await super().update_prices_and_tx_costs()
        self._clamp_maker_price_to_own_book()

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

        # A limit order is only a maker fill if it rests, which is true for the
        # maker leg solely because _clamp_maker_price_to_own_book keeps it off the
        # far side. Everything else pays taker. The connectors' own fee schemas
        # are unreliable here (bybit's ships maker 0.06% / taker 0.01%, inverted),
        # so prefer the strategy's own measured rates when available.
        is_maker = order_type.is_limit_type() and exchange == self.maker_connector
        strategy_config = getattr(self._strategy, "config", None)
        rate = None
        if strategy_config is not None:
            rate = getattr(
                strategy_config, "maker_fee_pct" if is_maker else "taker_fee_pct", None
            )
        if rate is not None:
            return Decimal(str(rate)) * order_amount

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

        super().process_order_failed_event(_, market, event)

    def early_stop(self, keep_position: bool = False):
        super().early_stop(keep_position=keep_position)

    async def control_shutdown_process(self):
        m_done = self.maker_order.is_done if self.maker_order else False
        t_done = self.taker_order.is_done if self.taker_order else False
        self.logger().info(
            f"[PerpXEMM] control_shutdown_process: "
            f"maker_done={m_done} taker_done={t_done}"
        )
        if m_done and t_done:
            self.close_type = CloseType.COMPLETED
            self.logger().info(
                f"[PerpXEMM] Both orders done -> COMPLETED. "
                f"{self.maker_trading_pair}"
            )
            self.stop()
        else:
            self.logger().info(
                f"[PerpXEMM] Waiting for orders: "
                f"maker={self.maker_order.order_id[:12] if self.maker_order else 'None'} "
                f"taker={self.taker_order.order_id[:12] if self.taker_order else 'None'}"
            )

    def get_custom_info(self) -> Dict:
        info = super().get_custom_info()
        try:
            if self.maker_order and self.maker_order.order:
                info["maker_avg_fill_price"] = self.maker_order.average_executed_price
            if self.taker_order and self.taker_order.order:
                info["taker_avg_fill_price"] = self.taker_order.average_executed_price
        except Exception:
            pass
        return info

    def get_net_pnl_quote(self) -> Decimal:
        if not (self.is_closed and self.maker_order and self.taker_order
                and self.maker_order.is_done and self.taker_order.is_done):
            return Decimal("0")
        maker_pnl = self.maker_order.executed_amount_base * self.maker_order.average_executed_price
        taker_pnl = self.taker_order.executed_amount_base * self.taker_order.average_executed_price
        try:
            fees = self.get_cum_fees_quote()
        except Exception:
            fees = Decimal("0")
        if self.maker_order_side == TradeType.BUY:
            return taker_pnl - maker_pnl - fees
        else:
            return maker_pnl - taker_pnl - fees
