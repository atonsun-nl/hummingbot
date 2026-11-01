"""Runtime fixes required by the v4 strategy for the current Bybit connector.

The adapter is deliberately scoped to connector instances used by this script.  It
does not mutate Hummingbot's shared connector source and can be removed when the
upstream implementation contains the same fixes.
"""

import logging
from decimal import Decimal
from types import MethodType
from typing import Any, Dict, Tuple

from hummingbot.connector.derivative.bybit_perpetual import (
    bybit_perpetual_constants as CONSTANTS,
    bybit_perpetual_utils as bybit_utils,
    bybit_perpetual_web_utils as web_utils,
)
from hummingbot.connector.derivative.position import Position
from hummingbot.core.data_type.common import OrderType, PositionAction, PositionMode, PositionSide, TradeType
from hummingbot.core.utils.async_utils import safe_ensure_future

_log = logging.getLogger("hummingbot.strategy.xemm_perp_v4.bybit_adapter")
ZERO = Decimal("0")


def _position_side(position_msg: Dict[str, Any]) -> PositionSide | None:
    """Map Bybit hedge-mode positionIdx before falling back to side."""
    try:
        position_idx = int(position_msg.get("positionIdx", 0) or 0)
    except (TypeError, ValueError):
        position_idx = 0
    if position_idx == 1:
        return PositionSide.LONG
    if position_idx == 2:
        return PositionSide.SHORT
    raw_side = str(position_msg.get("side", ""))
    if raw_side == "Buy":
        return PositionSide.LONG
    if raw_side == "Sell":
        return PositionSide.SHORT
    return None


async def _process_account_position_event_v4(self, position_msg: Dict[str, Any]):
    exchange_pair = position_msg["symbol"]
    trading_pair = await self.trading_pair_associated_to_exchange_symbol(symbol=exchange_pair)
    side = _position_side(position_msg)
    amount = Decimal(str(position_msg.get("size", "0") or "0"))

    # Bybit may publish a zero-size record with side="". In that case clear both
    # hedge slots; the old implementation treated it as SHORT and left LONG stale.
    if side is None:
        if amount == ZERO:
            if self.position_mode == PositionMode.HEDGE:
                for candidate in (PositionSide.LONG, PositionSide.SHORT):
                    key = self._perpetual_trading.position_key(trading_pair, candidate)
                    self._perpetual_trading.remove_position(key)
            else:
                key = self._perpetual_trading.position_key(trading_pair, PositionSide.LONG)
                self._perpetual_trading.remove_position(key)
        safe_ensure_future(self._update_balances())
        return

    key = self._perpetual_trading.position_key(trading_pair, side)
    if amount == ZERO:
        self._perpetual_trading.remove_position(key)
        safe_ensure_future(self._update_balances())
        return

    unrealized_raw = position_msg.get("unrealisedPnl", position_msg.get("unrealizedPnl", "0"))
    position = Position(
        trading_pair=trading_pair,
        position_side=side,
        unrealized_pnl=Decimal(str(unrealized_raw or "0")),
        entry_price=Decimal(str(position_msg.get("entryPrice", "0") or "0")),
        amount=amount * (Decimal("-1") if side == PositionSide.SHORT else Decimal("1")),
        leverage=Decimal(str(position_msg.get("leverage", "1") or "1")),
    )
    self._perpetual_trading.set_position(key, position)
    safe_ensure_future(self._update_balances())


async def _place_order_v4(
    self,
    order_id: str,
    trading_pair: str,
    amount: Decimal,
    trade_type: TradeType,
    order_type: OrderType,
    price: Decimal,
    position_action: PositionAction = PositionAction.NIL,
    **kwargs,
) -> Tuple[str, float]:
    """Bybit v5 supports PostOnly although this connector omits LIMIT_MAKER."""
    position_idx = self._get_position_idx(trade_type, position_action)
    is_limit = order_type in (OrderType.LIMIT, OrderType.LIMIT_MAKER)
    data = {
        "category": "linear" if bybit_utils.is_linear_perpetual(trading_pair) else "inverse",
        "side": "Buy" if trade_type == TradeType.BUY else "Sell",
        "symbol": await self.exchange_symbol_associated_to_pair(trading_pair),
        "qty": str(amount),
        "timeInForce": "PostOnly" if order_type == OrderType.LIMIT_MAKER else CONSTANTS.DEFAULT_TIME_IN_FORCE,
        "closeOnTrigger": position_action == PositionAction.CLOSE,
        "orderLinkId": order_id,
        "reduceOnly": position_action == PositionAction.CLOSE,
        "positionIdx": position_idx,
        "orderType": "Limit" if is_limit else CONSTANTS.ORDER_TYPE_MAP[order_type],
    }
    if is_limit:
        data["price"] = str(price)
    response = await self._api_post(
        path_url=CONSTANTS.PLACE_ACTIVE_ORDER_PATH_URL,
        data=data,
        is_auth_required=True,
        trading_pair=trading_pair,
        headers={"referer": CONSTANTS.HBOT_BROKER_ID},
        **kwargs,
    )
    self._validate_exchange_response(response, before_text="Error submitting order {order_id}: ")
    return str(response["result"]["orderId"]), self.current_timestamp


def install_bybit_runtime_fixes(connector) -> bool:
    """Install idempotent per-instance Bybit fixes. Returns True when applicable."""
    connector_name = str(getattr(connector, "name", "")).lower()
    if "bybit_perpetual" not in connector_name:
        return False
    if getattr(connector, "_xemm_v4_bybit_fixes", False):
        return True

    connector._process_account_position_event = MethodType(
        _process_account_position_event_v4, connector
    )
    connector._place_order = MethodType(_place_order_v4, connector)
    original_supported_order_types = connector.supported_order_types

    def supported_order_types_v4(self):
        supported = list(original_supported_order_types())
        if OrderType.LIMIT_MAKER not in supported:
            supported.append(OrderType.LIMIT_MAKER)
        return supported

    connector.supported_order_types = MethodType(supported_order_types_v4, connector)

    original_add_trading_pair = connector.add_trading_pair

    async def add_trading_pair_with_limits(self, trading_pair: str) -> bool:
        # Per-pair private endpoint IDs are absent when the pair was not part of
        # connector construction. Add them before funding/order-book REST calls.
        self._throttler.add_rate_limits(web_utils.build_rate_limits([trading_pair]))
        return await original_add_trading_pair(trading_pair)

    connector.add_trading_pair = MethodType(add_trading_pair_with_limits, connector)
    connector._xemm_v4_bybit_fixes = True
    _log.info("Installed v4 Bybit position/PnL and dynamic-rate-limit fixes")
    return True
