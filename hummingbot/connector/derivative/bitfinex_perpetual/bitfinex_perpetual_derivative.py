import asyncio
import json
import re
import time
from decimal import Decimal, InvalidOperation
from typing import List, Optional, Tuple
from urllib.parse import urlparse

import aiohttp
from bidict import bidict

from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_constants as C,
)
from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_utils as utils,
)
from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_web_utils,
)
from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source import (
    BitfinexPerpetualAPIOrderBookDataSource,
)
from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_user_stream_data_source import (
    BitfinexPerpetualAPIUserStreamDataSource,
)
from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_auth import (
    BitfinexPerpetualAuth,
)
from hummingbot.connector.derivative.position import Position
from hummingbot.connector.exchange.bitfinex.bitfinex_exchange import (
    BitfinexAPIError,
    BitfinexOrderNotFound,
    BitfinexOrderSubmissionUnknown,
)
from hummingbot.connector.perpetual_derivative_py_base import PerpetualDerivativePyBase
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.core.data_type.common import (
    OrderType,
    PositionAction,
    PositionMode,
    PositionSide,
    TradeType,
)
from hummingbot.core.data_type.in_flight_order import (
    InFlightOrder,
    OrderState,
    OrderUpdate,
    TradeUpdate,
)
from hummingbot.core.data_type.trade_fee import TokenAmount, TradeFeeBase
from hummingbot.core.event.events import FundingPaymentCompletedEvent, MarketEvent, OrderTrackingStateEvent
from hummingbot.core.network_iterator import NetworkStatus
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.core.utils.estimate_fee import build_trade_fee
from hummingbot.core.web_assistant.connections.data_types import RESTMethod


class BitfinexPerpetualDerivative(PerpetualDerivativePyBase):
    web_utils = bitfinex_perpetual_web_utils
    SHORT_POLL_INTERVAL = 5.0
    LONG_POLL_INTERVAL = 30.0

    def __init__(
        self,
        bitfinex_perpetual_api_key=None,
        bitfinex_perpetual_secret_key=None,
        balance_asset_limit=None,
        rate_limits_share_pct=Decimal("100"),
        trading_pairs=None,
        trading_required=True,
        domain=C.DEFAULT_DOMAIN,
    ):
        self._api_key = bitfinex_perpetual_api_key
        self._secret_key = bitfinex_perpetual_secret_key
        self._domain = domain
        self._trading_pairs = list(trading_pairs or [])
        self._trading_required = trading_required
        self._private_request_lock = asyncio.Lock()
        self._private_ready = False
        self._balances_initialized = False
        self._positions_initialized = False
        self._wallet_update_revision = 0
        self._wallet_snapshot_request = 0
        self._position_update_revision = 0
        self._position_snapshot_request = 0
        self._user_snapshots = set()
        self._unknown_available = set()
        self._last_known_available = {}
        self._wallet_balance_epoch = 0
        self._submission_unknown = set()
        self._submitted_rows = {}
        self._last_cid = 0
        self._symbols = bidict()
        self._processed_funding_ledger_ids = set()
        self._funding_history_scanned = set()
        self._unresolved_funding_ledgers = {}
        self._max_leverage = {}
        super().__init__(balance_asset_limit, rate_limits_share_pct)

    @property
    def name(self):
        return C.EXCHANGE_NAME

    @property
    def authenticator(self):
        return BitfinexPerpetualAuth(self._api_key, self._secret_key, submit_check=self._check_submit_request)

    @property
    def rate_limits_rules(self):
        return C.RATE_LIMITS

    @property
    def domain(self):
        return self._domain

    @property
    def client_order_id_max_length(self):
        return 14

    @property
    def client_order_id_prefix(self):
        return ""

    @property
    def trading_rules_request_path(self):
        return C.FUTURES_PAIRS

    @property
    def trading_pairs_request_path(self):
        return C.FUTURES_PAIRS

    @property
    def check_network_request_path(self):
        return C.STATUS

    @property
    def trading_pairs(self):
        return self._trading_pairs

    @property
    def is_trading_required(self):
        return self._trading_required

    @property
    def funding_fee_poll_interval(self) -> int:
        return 120

    @property
    def is_cancel_request_in_exchange_synchronous(self):
        return False

    @property
    def status_dict(self):
        result = super().status_dict
        result["account_balance"] = not self.is_trading_required or self._balances_initialized
        result["verified_order_books"] = self._orderbook_ds.is_ready()
        result["no_unresolved_submissions"] = not self._submission_unknown
        result["account_positions"] = not self.is_trading_required or self._positions_initialized
        result["collateral_available"] = not self.is_trading_required or all(
            self._collateral_is_known(p) for p in self._trading_pairs
        )
        return result

    @staticmethod
    def _to_finite_decimal(value):
        if value is None:
            return None
        try:
            d = Decimal(str(value))
            if d.is_finite():
                return d
        except (InvalidOperation, TypeError, ValueError):
            pass
        return None

    def _invalidate_available_balances(self, epoch: int) -> None:
        if epoch == self._wallet_balance_epoch:
            return
        self._wallet_balance_epoch = epoch
        for currency in self._account_balances.keys() | self._account_available_balances.keys():
            available = self._to_finite_decimal(self._account_available_balances.get(currency))
            if available is not None and currency not in self._unknown_available:
                self._last_known_available[currency] = available
            self._account_available_balances[currency] = Decimal("0")
            self._unknown_available.add(currency)

    def _collateral_is_known(self, trading_pair: str) -> bool:
        token = self.get_buy_collateral_token(trading_pair)
        if token in self._unknown_available:
            return False
        avail = self._account_available_balances.get(token)
        if avail is None or not (isinstance(avail, Decimal) and avail.is_finite()):
            return False
        return True

    def _is_user_stream_initialized(self):
        ds = self._user_stream_tracker.data_source
        return not self.is_trading_required or (
            self._private_ready and ds.authenticated and time.time() - ds.last_recv_time < C.STREAM_TIMEOUT
        )

    def supported_position_modes(self) -> List[PositionMode]:
        return [PositionMode.ONEWAY]

    def get_buy_collateral_token(self, trading_pair: str) -> str:
        parts = trading_pair.split("-")
        return parts[1] if len(parts) == 2 else "USDT"

    def get_sell_collateral_token(self, trading_pair: str) -> str:
        parts = trading_pair.split("-")
        return parts[1] if len(parts) == 2 else "USDT"

    def supported_order_types(self):
        return [OrderType.LIMIT, OrderType.LIMIT_MAKER, OrderType.MARKET]

    def _create_web_assistants_factory(self):
        return self.web_utils.build_api_factory(self._throttler, self._auth)

    def _create_order_book_data_source(self):
        return BitfinexPerpetualAPIOrderBookDataSource(self._trading_pairs, self, self._web_assistants_factory)

    def _create_user_stream_data_source(self):
        return BitfinexPerpetualAPIUserStreamDataSource(self._auth, self, self._web_assistants_factory)

    async def _init_funding_info(self):
        for trading_pair in self.trading_pairs:
            while True:
                try:
                    funding_info = await self._orderbook_ds.get_funding_info(trading_pair)
                    self._perpetual_trading.initialize_funding_info(funding_info)
                    break
                except (IOError, aiohttp.ClientError) as error:
                    self.logger().warning(f"Bitfinex funding initialization retry for {trading_pair}: {error}")
                    await self._sleep(5)

    def _is_request_exception_related_to_time_synchronizer(self, request_exception):
        return False

    async def _update_time_synchronizer(self, pass_on_non_cancelled_error=False):
        """Bitfinex authenticates with a monotonic nonce, without a server-time offset."""
        return

    def _check_submission_readiness(self, is_close):
        if is_close:
            if not self._is_user_stream_initialized():
                raise BitfinexAPIError(None, "Bitfinex perpetual private stream is not ready for position close")
        elif not self.ready:
            raise BitfinexAPIError(None, "Bitfinex perpetual is not synchronized; new orders are paused")

    def _check_submit_request(self, request):
        if urlparse(request.url).path == C.SUBMIT:
            body = json.loads(request.data) if isinstance(request.data, str) else request.data
            is_close = bool(int(body.get("flags", 0)) & C.REDUCE_ONLY)
            self._check_submission_readiness(is_close)
            if not is_close:
                symbol = body.get("symbol")
                pair = self._pair_for_public_symbol(symbol) if symbol else None
                if pair and not self._collateral_is_known(pair):
                    raise BitfinexAPIError(None, f"Bitfinex perpetual available collateral is unknown for {pair}")

    async def _persist_tracking_state(self):
        future = asyncio.get_running_loop().create_future()
        try:
            self.trigger_event(
                MarketEvent.OrderTrackingState, OrderTrackingStateEvent(timestamp=self._time(), recording_future=future)
            )
            if not await asyncio.wait_for(future, timeout=C.ORDER_STATE_RECORDING_TIMEOUT):
                raise IOError("Bitfinex order tracking state was not saved; refusing to submit")
        finally:
            if not future.done():
                future.cancel()

    def restore_tracking_states(self, saved_states):
        super().restore_tracking_states(saved_states)
        for order in self._order_tracker.all_updatable_orders.values():
            if order.exchange_order_id is None:
                self._submission_unknown.add(order.client_order_id)

    async def _fail_pending_submission(self, order, timestamp, error_type, error_message):
        if order.exchange_order_id is not None or order.current_state is not OrderState.PENDING_CREATE:
            return
        task = self._order_tracker.process_order_update(
            OrderUpdate(
                trading_pair=order.trading_pair,
                client_order_id=order.client_order_id,
                update_timestamp=timestamp,
                new_state=OrderState.FAILED,
                misc_updates={"error_type": str(error_type), "error_message": str(error_message)},
            )
        )
        if asyncio.isfuture(task) or asyncio.iscoroutine(task):
            await task
        await self._persist_tracking_state()
        self._submission_unknown.discard(order.client_order_id)

    def _is_order_not_found_during_status_update_error(self, status_update_exception):
        return isinstance(status_update_exception, BitfinexOrderNotFound)

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception):
        return False

    async def _api_request(
        self,
        path_url,
        overwrite_url=None,
        method=RESTMethod.GET,
        params=None,
        data=None,
        is_auth_required=False,
        return_err=False,
        limit_id=None,
        headers=None,
        **kwargs,
    ):
        async def request():
            try:
                assistant = await self._web_assistants_factory.get_rest_assistant()
                url = overwrite_url or await self._api_request_url(path_url, is_auth_required=is_auth_required)
                result = await assistant.execute_request(
                    url=url,
                    method=method,
                    params=params,
                    data=data,
                    is_auth_required=is_auth_required,
                    return_err=return_err,
                    throttler_limit_id=limit_id or path_url,
                    headers=headers,
                    timeout=15.0,
                )
            except IOError as error:
                match = re.search(r"HTTP status is (\d+)", str(error))
                if match and 400 <= int(match[1]) < 500 and int(match[1]) != 408:
                    raise BitfinexAPIError(int(match[1]), str(error)) from error
                raise
            if isinstance(result, list) and result and result[0] == "error":
                raise BitfinexAPIError(result[1], result[2])
            if isinstance(result, dict) and "error" in result:
                raise BitfinexAPIError(result.get("code"), result["error"])
            return result

        if is_auth_required:
            async with self._private_request_lock:
                return await request()
        return await request()

    @staticmethod
    def _pair_rows(info):
        return info[0] if info and isinstance(info[0], list) and (not info[0] or isinstance(info[0][0], list)) else info

    def _initialize_trading_pair_symbols_from_exchange_info(self, exchange_info):
        mapping = bidict()
        for symbol, _ in self._pair_rows(exchange_info):
            if symbol.startswith("TEST") or not symbol.endswith(":USTF0") or "IXF0" in symbol:
                continue
            try:
                mapping["t" + symbol] = utils.trading_pair_from_symbol(symbol)
            except ValueError:
                self.logger().debug(f"Skipping unsupported Bitfinex perpetual symbol {symbol}")
        self._set_trading_pair_symbol_map(mapping)

    def _set_trading_pair_symbol_map(self, trading_pair_and_symbol_map):
        self._symbols = bidict(trading_pair_and_symbol_map or {})
        super()._set_trading_pair_symbol_map(trading_pair_and_symbol_map)

    def _pair_for_public_symbol(self, symbol):
        return self._symbols.get(symbol) or self._symbols.get("t" + symbol if not symbol.startswith("t") else symbol)

    async def _format_trading_rules(self, exchange_info):
        rules = []
        max_leverage = {}
        for symbol, info in self._pair_rows(exchange_info):
            if symbol.startswith("TEST") or not symbol.endswith(":USTF0") or "IXF0" in symbol:
                continue
            try:
                pair = utils.trading_pair_from_symbol(symbol)
                # INITIAL_MARGIN is a fraction at index 8 (0.01 = 1%); index 0 is FIRST_TRADE.
                initial_margin = Decimal(str(info[8]))
                if not initial_margin.is_finite() or not Decimal("0") < initial_margin <= Decimal("1"):
                    raise ValueError("Invalid initial margin")
                pair_max_leverage = min(100, int(Decimal("1") / initial_margin))
                rules.append(
                    TradingRule(
                        pair,
                        min_order_size=Decimal(str(info[3])),
                        max_order_size=Decimal(str(info[4])),
                        min_price_increment=Decimal("1e-8"),
                        min_base_amount_increment=Decimal("1e-8"),
                        buy_order_collateral_token=self.get_buy_collateral_token(pair),
                        sell_order_collateral_token=self.get_sell_collateral_token(pair),
                    )
                )
                max_leverage[pair] = pair_max_leverage
            except (InvalidOperation, ValueError, IndexError, TypeError):
                self.logger().warning(f"Skipping malformed Bitfinex perpetual trading rule for {symbol}")
        self._max_leverage = max_leverage
        return rules

    def get_order_price_quantum(self, trading_pair, price):
        return utils.price_quantum(price)

    def get_order_size_quantum(self, trading_pair, order_size):
        return Decimal("1e-8")

    async def _get_last_traded_price(self, trading_pair):
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        return float((await self._api_get(path_url=C.TICKER.format(symbol=symbol), limit_id=C.TICKER))[6])

    async def check_network(self):
        try:
            status = await self._api_get(path_url=C.STATUS)
            return NetworkStatus.CONNECTED if status == [1] else NetworkStatus.NOT_CONNECTED
        except Exception:
            return NetworkStatus.NOT_CONNECTED

    def _get_fee(
        self,
        base_currency: str,
        quote_currency: str,
        order_type: OrderType,
        order_side: TradeType,
        position_action: PositionAction,
        amount: Decimal,
        price: Decimal = Decimal("NaN"),
        is_maker: Optional[bool] = None,
    ) -> TradeFeeBase:
        return build_trade_fee(
            self.name,
            order_type is OrderType.LIMIT_MAKER if is_maker is None else is_maker,
            base_currency=base_currency,
            quote_currency=quote_currency,
            order_type=order_type,
            order_side=order_side,
            amount=amount,
            price=price,
        )

    async def _make_trading_rules_request(self):
        info, pairs = await asyncio.gather(
            self._api_get(path_url=C.FUTURES_PAIRS),
            self._api_get(path_url=C.FUTURES_PAIR_LIST),
        )
        allowed = set(pairs[0] if pairs and isinstance(pairs[0], list) else pairs)
        return [[row for row in self._pair_rows(info) if row[0] in allowed]]

    async def _make_trading_pairs_request(self):
        return await self._make_trading_rules_request()

    async def _update_trading_fees(self):
        return

    def _next_client_order_id(self):
        self._last_cid = max(time.time_ns() // 1000 % (1 << 45), self._last_cid + 1)
        if self._last_cid >= 1 << 45:
            raise ValueError("Bitfinex client order ID exhausted")
        return str(self._last_cid)

    def buy(self, trading_pair, amount, order_type=OrderType.LIMIT, price=Decimal("NaN"), **kwargs):
        return self._submit(TradeType.BUY, trading_pair, amount, order_type, price, **kwargs)

    def sell(self, trading_pair, amount, order_type=OrderType.LIMIT, price=Decimal("NaN"), **kwargs):
        return self._submit(TradeType.SELL, trading_pair, amount, order_type, price, **kwargs)

    def _submit(self, side, pair, amount, order_type, price, **kwargs):
        cid = self._next_client_order_id()
        kwargs.setdefault("position_action", PositionAction.OPEN)
        safe_ensure_future(self._create_order(side, cid, pair, amount, order_type, price, **kwargs))
        return cid

    @staticmethod
    def _notification_order(response):
        if not isinstance(response, list) or len(response) < 8:
            raise BitfinexOrderSubmissionUnknown("Malformed Bitfinex notification")
        if response[6] in ("ERROR", "FAILURE"):
            code = response[5] if isinstance(response, list) and len(response) > 5 else None
            text = str(response[7]) if len(response) > 7 else "Order operation rejected"
            raise BitfinexAPIError(code, text)
        if response[6] != "SUCCESS":
            raise BitfinexOrderSubmissionUnknown("Unrecognized Bitfinex notification status")
        row = response[4]
        if isinstance(row, list) and row and isinstance(row[0], list):
            row = row[0]
        if not isinstance(row, list) or len(row) < 18:
            raise BitfinexOrderSubmissionUnknown("Malformed Bitfinex order acknowledgement")
        if row[0] is None or int(row[0]) <= 0:
            raise BitfinexOrderSubmissionUnknown("Missing Bitfinex exchange order ID")
        return row

    async def _place_order(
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
        is_close = position_action is PositionAction.CLOSE
        self._check_submission_readiness(is_close)
        if not is_close and not self._collateral_is_known(trading_pair):
            raise BitfinexAPIError(None, f"Bitfinex perpetual available collateral is unknown for {trading_pair}")
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        leverage = kwargs.get("leverage")
        if leverage is None or leverage <= 0:
            if position_action is PositionAction.CLOSE:
                pos = self.account_positions.get(trading_pair)
                if pos is not None and pos.leverage > 0:
                    leverage = int(pos.leverage)
                else:
                    leverage = self.get_leverage(trading_pair)
            else:
                leverage = self.get_leverage(trading_pair)
        if not 1 <= leverage <= 100:
            raise BitfinexAPIError(None, "Bitfinex leverage must be between 1 and 100")
        if position_action is not PositionAction.CLOSE:
            max_leverage = self._max_leverage.get(trading_pair)
            if max_leverage is None or leverage > max_leverage:
                raise BitfinexAPIError(None, "Bitfinex leverage exceeds the verified instrument limit")
        flags = 0
        if order_type is OrderType.LIMIT_MAKER:
            flags |= C.POST_ONLY
        if position_action is PositionAction.CLOSE:
            flags |= C.REDUCE_ONLY

        body = {
            "type": "MARKET" if order_type is OrderType.MARKET else "LIMIT",
            "symbol": symbol,
            "amount": format(amount if trade_type is TradeType.BUY else -amount, "f"),
            "price": "0" if order_type is OrderType.MARKET else format(price, "f"),
            "cid": int(order_id),
            "lev": leverage,
            "meta": {"protect_selfmatch": 1},
        }
        if flags > 0:
            body["flags"] = flags

        try:
            response = await self._api_post(path_url=C.SUBMIT, data=body, is_auth_required=True)
            row = self._notification_order(response)
            if str(row[2]) != order_id:
                raise BitfinexOrderSubmissionUnknown("Bitfinex acknowledgement CID mismatch")
        except BitfinexAPIError:
            raise
        except (IOError, asyncio.TimeoutError, aiohttp.ClientError, ValueError, TypeError) as error:
            raise BitfinexOrderSubmissionUnknown(
                "Submit outcome unknown; reconcile CID before sending new orders"
            ) from error
        self._submitted_rows[order_id] = row
        return str(row[0]), float(row[4]) / 1000

    async def _place_order_and_process_update(self, order: InFlightOrder, **kwargs) -> str:
        await self._persist_tracking_state()
        position_action = getattr(order, "position", PositionAction.NIL)
        if position_action == PositionAction.NIL:
            position_action = kwargs.get("position_action", PositionAction.OPEN)
        kwargs["position_action"] = position_action
        if "leverage" not in kwargs:
            order_lev = getattr(order, "leverage", None)
            if order_lev is not None and order_lev > 0:
                kwargs["leverage"] = int(order_lev)
        try:
            venue_id, _ = await self._place_order(
                order_id=order.client_order_id,
                trading_pair=order.trading_pair,
                amount=order.amount,
                trade_type=order.trade_type,
                order_type=order.order_type,
                price=order.price,
                **kwargs,
            )
        except BitfinexOrderSubmissionUnknown:
            if order.current_state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED):
                self._submission_unknown.discard(order.client_order_id)
                return order.exchange_order_id
            if order.exchange_order_id is not None:
                # WS may have confirmed (and even completed) the order while REST was awaiting its ACK.
                self._submission_unknown.discard(order.client_order_id)
                return order.exchange_order_id
            self._submission_unknown.add(order.client_order_id)
            self.logger().warning(
                f"Bitfinex submit {order.client_order_id} unresolved; tracking retained, no resubmission"
            )
            return None
        except BitfinexAPIError as error:
            await self._fail_pending_submission(order, self._time(), type(error).__name__, str(error))
            return order.exchange_order_id
        row = self._submitted_rows.pop(order.client_order_id)
        if order.current_state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED):
            return order.exchange_order_id or venue_id
        order.update_exchange_order_id(venue_id)
        try:
            if order.current_state is OrderState.PENDING_CREATE or float(row[5]) / 1000 >= order.last_update_timestamp:
                await self._process_order_row(row)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self._private_ready = False
            self.logger().warning(f"Accepted Bitfinex order {order.client_order_id} needs reconciliation: {error}")
        return venue_id

    async def _place_cancel(self, order_id, tracked_order):
        if tracked_order.exchange_order_id:
            body = {"id": int(tracked_order.exchange_order_id)}
        else:
            from datetime import datetime, timezone

            body = {
                "cid": int(order_id),
                "cid_date": datetime.fromtimestamp(tracked_order.creation_timestamp, timezone.utc).strftime("%Y-%m-%d"),
            }
        try:
            response = await self._api_post(path_url=C.CANCEL, data=body, is_auth_required=True)
        except asyncio.TimeoutError as error:
            raise IOError("Bitfinex cancel outcome unknown; retaining tracking until reconciliation") from error
        self._notification_order(response)
        return True

    async def _execute_order_cancel_and_process_update(self, order: InFlightOrder) -> bool:
        cancelled = await self._place_cancel(order.client_order_id, order)
        if cancelled and order.current_state not in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED):
            # Apply the native update without queueing another task between this guard
            # and the state change: a WS terminal event may already be queued.
            await self._order_tracker._process_order_update(
                OrderUpdate(
                    client_order_id=order.client_order_id,
                    trading_pair=order.trading_pair,
                    update_timestamp=self._time(),
                    new_state=OrderState.PENDING_CANCEL,
                )
            )
        return cancelled

    def _tracked_order_for_row(self, row):
        orders = self._order_tracker.all_fillable_orders
        order = orders.get(str(row[2]))
        if order is None:
            order = next((o for o in orders.values() if o.exchange_order_id == str(row[0])), None)
        if order is not None and row[3] != self._symbols.inverse.get(order.trading_pair):
            raise ValueError("Bitfinex order symbol mismatch")
        return order

    @classmethod
    def _state_from_row(cls, row):
        status = str(row[13]).upper()
        if "CANCELED" in status or "INSUFFICIENT" in status:
            return OrderState.CANCELED
        if status.startswith("EXECUTED"):
            return OrderState.FILLED
        if status.startswith("RSN_") or "REJECT" in status:
            return OrderState.FAILED
        if status.startswith(("ACTIVE", "PARTIALLY FILLED")):
            return (
                OrderState.PARTIALLY_FILLED
                if abs(Decimal(str(row[6]))) < abs(Decimal(str(row[7])))
                else OrderState.OPEN
            )
        cls.logger().warning(f"Unrecognized Bitfinex order state '{status}', mapping safely to FAILED")
        return OrderState.FAILED

    @staticmethod
    def _executed_base(row):
        return max(Decimal("0"), abs(Decimal(str(row[7]))) - abs(Decimal(str(row[6]))))

    @staticmethod
    def _require_complete_fills(order, expected, state):
        if state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED):
            if expected - order.executed_amount_base > Decimal("1e-12"):
                raise IOError("Bitfinex final order state arrived before its executions; retaining tracking")

    async def _process_order_row(self, row):
        order = self._tracked_order_for_row(row)
        if order is None:
            return
        if (
            order.current_state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED)
            and order.client_order_id not in self._order_tracker.lost_orders
        ):
            return
        order.update_exchange_order_id(str(row[0]))
        self._submission_unknown.discard(order.client_order_id)
        state = self._state_from_row(row)
        if state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED):
            for trade in await self._all_trade_updates_for_order(order):
                self._order_tracker.process_trade_update(trade)
            self._require_complete_fills(order, self._executed_base(row), state)
        if (
            order.current_state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED)
            and order.client_order_id not in self._order_tracker.lost_orders
        ):
            return
        update = OrderUpdate(
            trading_pair=order.trading_pair,
            client_order_id=order.client_order_id,
            exchange_order_id=str(row[0]),
            update_timestamp=float(row[5]) / 1000,
            new_state=state,
        )
        result = self._order_tracker.process_order_update(update)
        if asyncio.isfuture(result) or asyncio.iscoroutine(result):
            await result
        if state is OrderState.FAILED:
            # Venue-confirmed rejection is final, unlike the native tracker's lost FAILED state.
            await self._persist_tracking_state()

    async def _request_order_status(self, tracked_order):
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=tracked_order.trading_pair)
        body = {"id": [int(tracked_order.exchange_order_id)]} if tracked_order.exchange_order_id else {}
        for path in (C.ORDERS, C.HISTORY):
            data = dict(body)
            if not body and path == C.HISTORY:
                data.update(
                    start=int(tracked_order.creation_timestamp * 1000) - 60000,
                    end=int(self._time() * 1000),
                    limit=2500,
                )
            while True:
                rows = await self._api_post(
                    path_url=path.format(symbol=symbol), data=dict(data), limit_id=path, is_auth_required=True
                )
                for row in rows:
                    if (tracked_order.exchange_order_id and str(row[0]) == tracked_order.exchange_order_id) or (
                        not tracked_order.exchange_order_id and str(row[2]) == tracked_order.client_order_id
                    ):
                        tracked_order.update_exchange_order_id(str(row[0]))
                        self._submission_unknown.discard(tracked_order.client_order_id)
                        return OrderUpdate(
                            trading_pair=tracked_order.trading_pair,
                            client_order_id=tracked_order.client_order_id,
                            exchange_order_id=str(row[0]),
                            update_timestamp=float(row[5]) / 1000,
                            new_state=self._state_from_row(row),
                            misc_updates={"bitfinex_executed_base": str(self._executed_base(row))},
                        )
                if body or path != C.HISTORY or len(rows) < data["limit"]:
                    break
                # The venue pages backwards by creation time, with an inclusive end boundary.
                # Keep that timestamp on the next page so orders sharing it are not skipped.
                oldest = min(int(row[4]) for row in rows)
                if oldest >= data["end"]:
                    raise BitfinexOrderNotFound(
                        f"History pagination cannot advance for {tracked_order.client_order_id}; retaining tracking"
                    )
                data["end"] = oldest

        # Absence, even after paging, does not prove rejection (history lag/retention limits).
        raise BitfinexOrderNotFound(f"Order {tracked_order.client_order_id} not found; retaining tracking")

    def _trade_update(self, row, order):
        if len(row) < 11 or row[9] is None:
            return None
        if str(row[3]) != order.exchange_order_id:
            raise ValueError("Bitfinex execution order ID mismatch")
        amount, price = abs(Decimal(str(row[4]))), Decimal(str(row[5]))
        fee_amount = -Decimal(str(row[9]))
        fee_token = utils.hb_currency(row[10] or order.quote_asset)
        position_action = getattr(order, "position", PositionAction.OPEN)
        fee = TradeFeeBase.new_perpetual_fee(
            self.trade_fee_schema(),
            position_action=position_action,
            flat_fees=[TokenAmount(token=fee_token, amount=fee_amount)],
        )
        return TradeUpdate(
            trade_id=str(row[0]),
            client_order_id=order.client_order_id,
            exchange_order_id=str(row[3]),
            trading_pair=order.trading_pair,
            fill_timestamp=float(row[2]) / 1000,
            fill_price=price,
            fill_base_amount=amount,
            fill_quote_amount=amount * price,
            fee=fee,
            is_taker=int(row[8]) != 1,
        )

    async def _all_trade_updates_for_order(self, order):
        if order.exchange_order_id is None:
            return []
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=order.trading_pair)
        rows = await self._api_post(
            path_url=C.TRADES.format(symbol=symbol, order_id=order.exchange_order_id),
            data={},
            limit_id=C.TRADES,
            is_auth_required=True,
        )
        return [update for row in rows if (update := self._trade_update(row, order)) is not None]

    async def _update_order_status(self):
        success = True
        ds = self._user_stream_tracker.data_source
        epoch = ds.epoch
        for order in list(self._order_tracker.all_updatable_orders.values()):
            try:
                update = await self._request_order_status(order)
                for trade in await self._all_trade_updates_for_order(order):
                    self._order_tracker.process_trade_update(trade)
                if (
                    order.current_state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED)
                    and order.client_order_id not in self._order_tracker.lost_orders
                ):
                    continue
                self._require_complete_fills(
                    order, Decimal(update.misc_updates["bitfinex_executed_base"]), update.new_state
                )
                task = self._order_tracker.process_order_update(update)
                if asyncio.isfuture(task) or asyncio.iscoroutine(task):
                    await task
                if update.new_state is OrderState.FAILED:
                    await self._persist_tracking_state()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                success = False
                self._private_ready = False
                self.logger().warning(f"Bitfinex reconciliation pending for {order.client_order_id}: {error}")
        if success and self._user_snapshots >= {"ws", "os", "ps"} and ds.authenticated and ds.epoch == epoch:
            self._private_ready = True
        return success

    def _apply_wallets(self, rows, snapshot=False):
        seen_currencies = set()
        ds = getattr(self._user_stream_tracker, "data_source", None)
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) < 3 or row[0] != "margin":
                continue
            raw_curr = str(row[1])
            if not raw_curr.endswith("F0"):
                continue
            currency = utils.hb_currency(raw_curr)
            seen_currencies.add(currency)

            total_dec = self._to_finite_decimal(row[2])
            if total_dec is not None:
                self._account_balances[currency] = total_dec

            avail_raw = row[4] if len(row) > 4 else None
            avail_dec = self._to_finite_decimal(avail_raw)
            if avail_dec is not None:
                self._account_available_balances[currency] = avail_dec
                self._unknown_available.discard(currency)
                self._last_known_available[currency] = avail_dec
                if ds is not None and hasattr(ds, "notify_wallet_known"):
                    ds.notify_wallet_known(raw_curr)
            else:
                if self._account_available_balances.get(currency, Decimal("0")) > Decimal("0"):
                    self._last_known_available[currency] = self._account_available_balances[currency]
                self._account_available_balances[currency] = Decimal("0")
                self._unknown_available.add(currency)

        if snapshot:
            currencies = (
                self._account_balances.keys()
                | self._account_available_balances.keys()
                | self._unknown_available
                | self._last_known_available.keys()
            )
            for cur in currencies - seen_currencies:
                self._account_balances.pop(cur, None)
                self._account_available_balances.pop(cur, None)
                self._unknown_available.discard(cur)
                self._last_known_available.pop(cur, None)
                raw_currency = "USTF0" if cur == "USDT" else f"{cur}F0"
                ds.notify_wallet_known(raw_currency)
            self._balances_initialized = True

    async def _update_balances(self):
        revision = self._wallet_update_revision
        self._wallet_snapshot_request += 1
        request_id = self._wallet_snapshot_request
        ds = self._user_stream_tracker.data_source
        epoch = ds.epoch
        rows = await self._api_post(path_url=C.WALLETS, data={}, is_auth_required=True)
        if revision != self._wallet_update_revision or request_id != self._wallet_snapshot_request or epoch != ds.epoch:
            self.logger().debug("Discarding Bitfinex wallet snapshot superseded by newer account data")
            return False
        self._apply_wallets(rows, snapshot=True)
        if ds.authenticated:
            for row in rows:
                if (
                    isinstance(row, (list, tuple))
                    and len(row) > 1
                    and row[0] == "margin"
                    and str(row[1]).endswith("F0")
                    and self._to_finite_decimal(row[4] if len(row) > 4 else None) is None
                ):
                    ds.request_wallet_calculation(row[1])
        return True

    async def _update_positions(self):
        revision = self._position_update_revision
        self._position_snapshot_request += 1
        request_id = self._position_snapshot_request
        epoch = self._user_stream_tracker.data_source.epoch
        rows = await self._api_post(path_url=C.POSITIONS, data={}, is_auth_required=True)
        if (
            revision != self._position_update_revision
            or request_id != self._position_snapshot_request
            or epoch != self._user_stream_tracker.data_source.epoch
        ):
            self.logger().debug("Discarding Bitfinex position snapshot superseded by newer account data")
            return False
        active_pairs = set()
        for row in rows:
            symbol = str(row[0])
            pair = self._pair_for_public_symbol(symbol)
            if pair is None or pair not in self._trading_pairs:
                continue
            # Filter derivatives positions (type == 1 or symbol ending in F0)
            is_deriv = (len(row) > 15 and row[15] == 1) or ("F0" in symbol)
            if not is_deriv:
                continue

            amount = Decimal(str(row[2]))
            status = str(row[1]).upper()
            if amount != Decimal("0") and status == "ACTIVE":
                active_pairs.add(pair)
                unrealized_pnl = Decimal(str(row[6])) if row[6] is not None else Decimal("0")
                entry_price = Decimal(str(row[3])) if row[3] is not None else Decimal("0")
                leverage = Decimal(str(row[9])) if row[9] is not None else Decimal("1")
                position = Position(
                    trading_pair=pair,
                    position_side=PositionSide.LONG if amount > 0 else PositionSide.SHORT,
                    unrealized_pnl=unrealized_pnl,
                    entry_price=entry_price,
                    amount=amount,
                    leverage=leverage,
                )
                self._perpetual_trading.set_position(pair, position)
            else:
                self._perpetual_trading.remove_position(pair)

        # Clear tracked positions that are not in the active venue positions
        for tracked_pair in list(self._perpetual_trading.account_positions.keys()):
            if tracked_pair not in active_pairs:
                self._perpetual_trading.remove_position(tracked_pair)
        self._positions_initialized = True
        return True

    async def _trading_pair_position_mode_set(self, mode: PositionMode, trading_pair: str) -> Tuple[bool, str]:
        if mode == PositionMode.ONEWAY:
            return True, ""
        return False, f"Position mode {mode} is not supported on Bitfinex perpetual"

    async def _fetch_account_position_mode(self) -> Optional[PositionMode]:
        return PositionMode.ONEWAY

    async def _set_trading_pair_leverage(self, trading_pair: str, leverage: int) -> Tuple[bool, str]:
        max_lev = self._max_leverage.get(trading_pair)
        if max_lev is None:
            return False, f"Trading rules for {trading_pair} have not supplied a valid leverage limit"
        if 1 <= leverage <= max_lev:
            self._perpetual_trading.set_leverage(trading_pair, leverage)
            return True, ""
        return False, f"Leverage {leverage} must be between 1 and {max_lev}"

    def _note_unattributed_status_samples(self, status_hist, ledger_mts: int) -> None:
        """Inspect status-history rows and assign none of them to a ledger payment.

        Official fields are MTS, NEXT_FUNDING_EVT_MTS and CURRENT_FUNDING. None of
        them identifies a ledger id. Ledger MTS is not settlement time, so an 8h
        window or a newer-sample sort is not attribution. Samples after the ledger
        timestamp and non-finite CURRENT_FUNDING values are ignored explicitly.
        """
        sample_times = []
        if isinstance(status_hist, list):
            for row in status_hist:
                if isinstance(row, (list, tuple)) and row and isinstance(row[0], (list, tuple)):
                    row = row[0]
                if not isinstance(row, (list, tuple)) or len(row) < 12:
                    continue
                sample_mts = row[0]
                if isinstance(sample_mts, bool) or not isinstance(sample_mts, (int, float)):
                    continue
                sample_mts = int(sample_mts)
                if sample_mts > int(ledger_mts):
                    continue
                if self._to_finite_decimal(row[11]) is None:
                    continue
                sample_times.append(sample_mts)
        sample_times.sort()
        if sample_times:
            self.logger().debug(
                "Ignoring Bitfinex status sample MTS %s for ledger %s; CURRENT_FUNDING is not a payment rate",
                sample_times[-1],
                ledger_mts,
            )

    async def _fetch_historical_funding_rate(self, symbol: str, mts: int) -> Optional[Decimal]:
        """Return None. Status history cannot be proven to belong to this ledger payment."""
        try:
            status_hist = await self._api_get(
                path_url=C.DERIV_STATUS_HIST.format(symbol=symbol),
                params={"end": mts, "limit": 1, "sort": -1},
                limit_id=C.DERIV_STATUS_HIST,
            )
            self._note_unattributed_status_samples(status_hist, mts)
        except Exception as e:
            self.logger().warning(f"Could not fetch historical status for funding payment at {mts}: {e}")
        return None

    def _funding_pair_from_description(self, description: str) -> Optional[str]:
        tokens = re.findall(
            r"(?<![A-Za-z0-9_:/-])(?:t?[A-Za-z0-9_]+F0:USTF0|[A-Za-z0-9_]+-USDT)(?![A-Za-z0-9_:/-])",
            description,
            re.IGNORECASE,
        )
        pairs = set()
        for token in tokens:
            if ":" in token:
                candidates = {pair for symbol, pair in self._symbols.items() if token in (symbol, symbol[1:])}
                if not candidates:
                    candidates = {
                        pair
                        for symbol, pair in self._symbols.items()
                        if token.lower() in (symbol.lower(), symbol[1:].lower())
                    }
                if len(candidates) != 1:
                    return None
                pairs.update(candidates)
            else:
                pairs.add(token.upper())
        return next(iter(pairs)) if len(pairs) == 1 else None

    async def _fetch_funding_payments(
        self, trading_pair: str, start_time: Optional[int] = None, limit: int = C.FUNDING_LEDGER_PAGE_SIZE
    ) -> List[Tuple[int, float, int, Decimal]]:
        await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        quote = trading_pair.split("-")[1]
        currency = "USTF0" if quote == "USDT" else f"{quote}F0"
        data = {"category": 29, "limit": limit, "end": int(self._time() * 1000)}
        unresolved = dict(self._unresolved_funding_ledgers.get(trading_pair, {}))
        if trading_pair not in self._funding_history_scanned:
            # Replay the available history once after every restart, even when the
            # recorder restored a newer payment cursor from the previous version.
            start_time = None
        elif unresolved and start_time is not None:
            start_time = min(start_time, min(unresolved.values()))
        if start_time is not None and start_time > 0:
            data["start"] = start_time

        matched_payments = []
        while True:
            rows = await self._api_post(
                path_url=C.LEDGERS.format(currency=currency),
                data=dict(data),
                limit_id=C.LEDGERS,
                is_auth_required=True,
            )
            for row in rows:
                ledger_id, mts = int(row[0]), int(row[3])
                desc = str(row[8]) if len(row) > 8 else ""
                pair = self._funding_pair_from_description(desc)
                if pair is None and ledger_id not in self._processed_funding_ledger_ids:
                    if ledger_id not in unresolved:
                        self.logger().warning(
                            f"Funding ledger {ledger_id} ({currency}, MTS {mts}) has no unambiguous instrument; "
                            "retaining it for history rescan"
                        )
                    unresolved[ledger_id] = mts
                elif pair != trading_pair or ledger_id in self._processed_funding_ledger_ids:
                    unresolved.pop(ledger_id, None)
                if pair == trading_pair:
                    if ledger_id not in self._processed_funding_ledger_ids:
                        # A formerly unknown, older payment must also survive a
                        # failed recorder commit while the saved cursor is newer.
                        unresolved[ledger_id] = mts
                    ts = float(mts) / 1000
                    amount = Decimal(str(row[5]))
                    matched_payments.append((ledger_id, ts, mts, amount))
            if len(rows) < limit:
                break
            oldest = min(int(row[3]) for row in rows)
            if oldest >= data["end"]:
                raise IOError("Funding history pagination cannot advance; retaining the persisted cursor")
            data["end"] = oldest
        # Do not retire unresolved IDs merely because a response omitted them.
        # Publish the scan state only after every page succeeded.
        self._unresolved_funding_ledgers[trading_pair] = unresolved
        self._funding_history_scanned.add(trading_pair)
        return matched_payments

    async def _fetch_last_fee_payment(self, trading_pair: str) -> Tuple[float, Optional[Decimal], Decimal]:
        payments = await self._fetch_funding_payments(trading_pair=trading_pair)
        if not payments:
            return 0.0, Decimal("0"), Decimal("0")
        ledger_id, ts, mts, amount = payments[0]
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        rate = await self._fetch_historical_funding_rate(symbol, mts)
        return ts, rate, amount

    def add_funding_payments_from_market_recorder(self, payments):
        for trading_pair, payment_id, timestamp in payments:
            if trading_pair in self.trading_pairs:
                self._processed_funding_ledger_ids.add(int(payment_id))
                self._last_funding_fee_payment_ts[trading_pair] = max(
                    self._last_funding_fee_payment_ts.get(trading_pair, 0), timestamp
                )

    async def _update_funding_payment(self, trading_pair: str, fire_event_on_new: bool) -> bool:
        if not fire_event_on_new:
            # Only persisted records restore the cursor; a startup snapshot must not
            # silently acknowledge payments missed before a restart.
            return True
        fetch_success = True
        try:
            prev_timestamp = self._last_funding_fee_payment_ts.get(trading_pair, 0)
            start_ms = int(prev_timestamp * 1000) if prev_timestamp > 0 else None
            payments = await self._fetch_funding_payments(trading_pair=trading_pair, start_time=start_ms)
            # Process in chronological order (oldest to newest)
            payments.sort(key=lambda x: (x[1], x[0]))

            symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
            for ledger_id, ts, mts, amount in payments:
                if ledger_id in self._processed_funding_ledger_ids:
                    continue

                rate = await self._fetch_historical_funding_rate(symbol, mts)
                recording_future = asyncio.get_running_loop().create_future()
                try:
                    self.trigger_event(
                        MarketEvent.FundingPaymentCompleted,
                        FundingPaymentCompletedEvent(
                            timestamp=ts,
                            market=self.name,
                            funding_rate=rate,
                            trading_pair=trading_pair,
                            amount=amount,
                            payment_id=str(ledger_id),
                            recording_future=recording_future,
                        ),
                    )
                    recorded = await asyncio.wait_for(recording_future, timeout=C.FUNDING_RECORDING_TIMEOUT)
                    if not recorded:
                        raise IOError(f"Funding ledger {ledger_id} was not saved; retaining it for retry")
                finally:
                    if not recording_future.done():
                        recording_future.cancel()
                action = "paid" if amount < Decimal("0") else "received"
                self.logger().info(f"Funding payment of {abs(amount)} {action} on {trading_pair} market.")
                self._processed_funding_ledger_ids.add(ledger_id)
                self._unresolved_funding_ledgers.get(trading_pair, {}).pop(ledger_id, None)
                self._last_funding_fee_payment_ts[trading_pair] = max(
                    self._last_funding_fee_payment_ts.get(trading_pair, 0), ts
                )

            if trading_pair not in self._last_funding_fee_payment_ts:
                self._last_funding_fee_payment_ts[trading_pair] = 0

        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger().network(
                f"Unexpected error while fetching funding payments for {trading_pair}.",
                exc_info=True,
                app_warning_msg=f"Could not fetch funding payments for {trading_pair}. Check network connection.",
            )
            fetch_success = False
        return fetch_success

    async def _process_user_event(self, event, event_epoch=None):
        ds = self._user_stream_tracker.data_source
        if event_epoch is not None and event_epoch != ds.epoch:
            return
        epoch = ds.epoch
        if isinstance(event, dict):
            if event.get("event") == "bitfinex_authenticated":
                self._user_snapshots.clear()
                self._private_ready = False
                self._invalidate_available_balances(epoch)
            return
        _, kind, data = event[:3]
        if kind in ("ws", "wu"):
            if ds.epoch != epoch:
                return
            self._wallet_update_revision += 1
            rows = data if kind == "ws" else [data]
            self._apply_wallets(rows, snapshot=kind == "ws")
            if kind == "ws":
                self._user_snapshots.add("ws")
            for row in rows:
                if (
                    isinstance(row, (list, tuple))
                    and len(row) > 1
                    and row[0] == "margin"
                    and str(row[1]).endswith("F0")
                    and self._to_finite_decimal(row[4] if len(row) > 4 else None) is None
                ):
                    self._user_stream_tracker.data_source.request_wallet_calculation(row[1])
        elif kind == "n":
            if isinstance(data, list) and len(data) >= 8 and data[1] == "on-req" and data[6] in ("ERROR", "FAILURE"):
                row = data[4]
                if isinstance(row, list) and row and isinstance(row[0], list):
                    row = row[0]
                if not isinstance(row, list) or len(row) < 4:
                    return
                order = self._order_tracker.all_updatable_orders.get(str(row[2]))
                if (
                    order is None
                    or order.exchange_order_id is not None
                    or order.current_state is not OrderState.PENDING_CREATE
                    or row[3] != self._symbols.inverse.get(order.trading_pair)
                ):
                    return
                await self._fail_pending_submission(order, float(data[0]) / 1000, data[5], data[7])
        elif kind in ("os", "on", "ou", "oc"):
            for row in data if kind == "os" else [data]:
                await self._process_order_row(row)
                if ds.epoch != epoch:
                    return
            if kind == "os":
                self._user_snapshots.add("os")
        elif kind in ("ps", "pn", "pu", "pc"):
            self._position_update_revision += 1
            if kind == "ps":
                rows = data if isinstance(data, list) and (not data or isinstance(data[0], list)) else [data]
                active_pairs = set()
                for r in rows:
                    pair = self._pair_for_public_symbol(r[0])
                    if pair and pair in self._trading_pairs:
                        amt = Decimal(str(r[2]))
                        status = str(r[1]).upper()
                        if amt != Decimal("0") and status == "ACTIVE":
                            active_pairs.add(pair)
                            pos = Position(
                                trading_pair=pair,
                                position_side=PositionSide.LONG if amt > 0 else PositionSide.SHORT,
                                unrealized_pnl=Decimal(str(r[6])) if r[6] is not None else Decimal("0"),
                                entry_price=Decimal(str(r[3])) if r[3] is not None else Decimal("0"),
                                amount=amt,
                                leverage=Decimal(str(r[9])) if r[9] is not None else Decimal("1"),
                            )
                            self._perpetual_trading.set_position(pair, pos)
                        else:
                            self._perpetual_trading.remove_position(pair)
                for tracked_pair in list(self._perpetual_trading.account_positions.keys()):
                    if tracked_pair not in active_pairs:
                        self._perpetual_trading.remove_position(tracked_pair)
                self._user_snapshots.add("ps")
                self._positions_initialized = True
            elif kind in ("pn", "pu"):
                pair = self._pair_for_public_symbol(data[0])
                if pair and pair in self._trading_pairs:
                    amt = Decimal(str(data[2]))
                    status = str(data[1]).upper()
                    if amt != Decimal("0") and status == "ACTIVE":
                        pos = Position(
                            trading_pair=pair,
                            position_side=PositionSide.LONG if amt > 0 else PositionSide.SHORT,
                            unrealized_pnl=Decimal(str(data[6])) if data[6] is not None else Decimal("0"),
                            entry_price=Decimal(str(data[3])) if data[3] is not None else Decimal("0"),
                            amount=amt,
                            leverage=Decimal(str(data[9])) if data[9] is not None else Decimal("1"),
                        )
                        self._perpetual_trading.set_position(pair, pos)
                    else:
                        self._perpetual_trading.remove_position(pair)
            elif kind == "pc":
                pair = self._pair_for_public_symbol(data[0])
                if pair:
                    self._perpetual_trading.remove_position(pair)
        elif kind == "tu":
            order = next(
                (o for o in self._order_tracker.all_fillable_orders.values() if o.exchange_order_id == str(data[3])),
                None,
            )
            if order is not None:
                update = self._trade_update(data, order)
                if update is not None:
                    self._order_tracker.process_trade_update(update)

        if ds.epoch == epoch and self._user_snapshots >= {"ws", "os", "ps"} and not self._private_ready:
            order_reconciled = await self._update_order_status()
            self._private_ready = False
            positions_reconciled = await self._update_positions()
            if (
                order_reconciled
                and positions_reconciled
                and ds.epoch == epoch
                and self._user_snapshots >= {"ws", "os", "ps"}
            ):
                self._private_ready = ds.authenticated

    async def _user_stream_event_listener(self):
        async for event in self._iter_user_event_queue():
            try:
                ds = self._user_stream_tracker.data_source
                if event.get("epoch") != ds.epoch or not ds.authenticated:
                    continue
                await self._process_user_event(event["data"], event_epoch=event.get("epoch"))
                if event["epoch"] != ds.epoch or not ds.authenticated:
                    self._private_ready = False
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self._private_ready = False
                self.logger().warning(f"Bitfinex perpetual user event reconciliation failed: {error}")
