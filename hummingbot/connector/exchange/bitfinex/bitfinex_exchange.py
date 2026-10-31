import asyncio
import re
import time
from decimal import Decimal

import aiohttp
from bidict import bidict

from hummingbot.connector.exchange.bitfinex import bitfinex_constants as C
from hummingbot.connector.exchange.bitfinex import bitfinex_utils as utils
from hummingbot.connector.exchange.bitfinex import bitfinex_web_utils
from hummingbot.connector.exchange.bitfinex.bitfinex_api_order_book_data_source import (
    BitfinexAPIOrderBookDataSource,
)
from hummingbot.connector.exchange.bitfinex.bitfinex_api_user_stream_data_source import (
    BitfinexAPIUserStreamDataSource,
)
from hummingbot.connector.exchange.bitfinex.bitfinex_auth import BitfinexAuth
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import (
    OrderState,
    OrderUpdate,
    TradeUpdate,
)
from hummingbot.core.data_type.trade_fee import TokenAmount, TradeFeeBase
from hummingbot.core.network_iterator import NetworkStatus
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.core.utils.estimate_fee import build_trade_fee
from hummingbot.core.web_assistant.connections.data_types import RESTMethod


class BitfinexAPIError(IOError):
    def __init__(self, code, text):
        self.code = code
        super().__init__(f"Bitfinex error {code}: {text}")


class BitfinexOrderNotFound(IOError):
    pass


class BitfinexOrderSubmissionUnknown(IOError):
    """The venue may have accepted the request. Keep tracking its CID; never resubmit blindly."""


class BitfinexExchange(ExchangePyBase):
    web_utils = bitfinex_web_utils
    SHORT_POLL_INTERVAL = 5.0
    LONG_POLL_INTERVAL = 30.0

    def __init__(
        self,
        bitfinex_api_key,
        bitfinex_secret_key,
        balance_asset_limit=None,
        rate_limits_share_pct=Decimal("100"),
        trading_pairs=None,
        trading_required=True,
        domain=C.DEFAULT_DOMAIN,
    ):
        self._api_key = bitfinex_api_key
        self._secret_key = bitfinex_secret_key
        self._domain = domain
        self._trading_pairs = list(trading_pairs or [])
        self._trading_required = trading_required
        self._private_request_lock = asyncio.Lock()
        self._private_ready = False
        self._balances_initialized = False
        self._user_snapshots = set()
        self._submission_unknown = set()
        self._submitted_rows = {}
        self._last_cid = 0
        self._symbols = bidict()
        super().__init__(balance_asset_limit, rate_limits_share_pct)

    @property
    def name(self):
        return "bitfinex"

    @property
    def authenticator(self):
        return BitfinexAuth(self._api_key, self._secret_key)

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
        return C.PAIRS

    @property
    def trading_pairs_request_path(self):
        return C.PAIRS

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
    def is_cancel_request_in_exchange_synchronous(self):
        return False

    @property
    def status_dict(self):
        result = super().status_dict
        result["account_balance"] = not self.is_trading_required or self._balances_initialized
        result["verified_order_books"] = self._orderbook_ds.is_ready()
        result["no_unresolved_submissions"] = not self._submission_unknown
        return result

    def _is_user_stream_initialized(self):
        ds = self._user_stream_tracker.data_source
        return not self.is_trading_required or (
            self._private_ready and ds.authenticated and time.time() - ds.last_recv_time < C.STREAM_TIMEOUT
        )

    def supported_order_types(self):
        return [OrderType.LIMIT, OrderType.LIMIT_MAKER, OrderType.MARKET]

    def _create_web_assistants_factory(self):
        return self.web_utils.build_api_factory(self._throttler, self._auth)

    def _create_order_book_data_source(self):
        return BitfinexAPIOrderBookDataSource(self._trading_pairs, self, self._web_assistants_factory)

    def _create_user_stream_data_source(self):
        return BitfinexAPIUserStreamDataSource(self._auth, self, self._web_assistants_factory)

    def _is_request_exception_related_to_time_synchronizer(self, request_exception):
        return False

    def _is_order_not_found_during_status_update_error(self, status_update_exception):
        return isinstance(status_update_exception, BitfinexOrderNotFound)

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception):
        # A network failure or an ambiguous cancel rejection is never evidence of a terminal order.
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
            if symbol.startswith("TEST"):
                continue
            try:
                mapping["t" + symbol] = utils.trading_pair_from_symbol(symbol)
            except ValueError:
                self.logger().debug(f"Skipping unsupported Bitfinex symbol {symbol}")
        self._set_trading_pair_symbol_map(mapping)

    def _set_trading_pair_symbol_map(self, trading_pair_and_symbol_map):
        self._symbols = bidict(trading_pair_and_symbol_map or {})
        super()._set_trading_pair_symbol_map(trading_pair_and_symbol_map)

    def _pair_for_public_symbol(self, symbol):
        return self._symbols.get(symbol)

    async def _format_trading_rules(self, exchange_info):
        rules = []
        for symbol, info in self._pair_rows(exchange_info):
            if symbol.startswith("TEST"):
                continue
            try:
                pair = utils.trading_pair_from_symbol(symbol)
                rules.append(
                    TradingRule(
                        pair,
                        min_order_size=Decimal(str(info[3])),
                        max_order_size=Decimal(str(info[4])),
                        min_price_increment=Decimal("1e-8"),
                        min_base_amount_increment=Decimal("1e-8"),
                    )
                )
            except (ValueError, IndexError):
                self.logger().warning(f"Skipping malformed Bitfinex trading rule for {symbol}")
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
        self, base_currency, quote_currency, order_type, order_side, amount, price=Decimal("NaN"), is_maker=None
    ):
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
        info, pairs = await asyncio.gather(self._api_get(path_url=C.PAIRS), self._api_get(path_url=C.PAIR_LIST))
        allowed = set(pairs[0])
        return [[row for row in self._pair_rows(info) if row[0] in allowed]]

    async def _make_trading_pairs_request(self):
        return await self._make_trading_rules_request()

    async def _update_trading_fees(self):
        # Zero public spot schedule; fee overrides affect estimates only. Executions use actual fees.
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
        safe_ensure_future(self._create_order(side, cid, pair, amount, order_type, price, **kwargs))
        return cid

    @staticmethod
    def _notification_order(response):
        if not isinstance(response, list) or len(response) < 8:
            raise BitfinexOrderSubmissionUnknown("Malformed Bitfinex notification")
        if response[6] in ("ERROR", "FAILURE"):
            code = response[5] if isinstance(response, list) and len(response) > 5 else None
            raise BitfinexAPIError(code, "Order operation rejected")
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

    async def _place_order(self, order_id, trading_pair, amount, trade_type, order_type, price, **kwargs):
        if not self.ready:
            raise BitfinexAPIError(None, "Bitfinex is not synchronized; new orders are paused")
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        body = {
            "type": "EXCHANGE MARKET" if order_type is OrderType.MARKET else "EXCHANGE LIMIT",
            "symbol": symbol,
            "amount": format(amount if trade_type is TradeType.BUY else -amount, "f"),
            "price": "0" if order_type is OrderType.MARKET else format(price, "f"),
            "cid": int(order_id),
            "meta": {"protect_selfmatch": 1},
        }
        if order_type is OrderType.LIMIT_MAKER:
            body["flags"] = C.POST_ONLY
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

    async def _place_order_and_process_update(self, order, **kwargs):
        try:
            venue_id, _ = await self._place_order(
                order.client_order_id,
                order.trading_pair,
                order.amount,
                order.trade_type,
                order.order_type,
                order.price,
                **kwargs,
            )
        except BitfinexOrderSubmissionUnknown:
            self._submission_unknown.add(order.client_order_id)
            self.logger().warning(
                f"Bitfinex submit {order.client_order_id} unresolved; tracking retained, no resubmission"
            )
            return None
        order.update_exchange_order_id(venue_id)
        update = OrderUpdate(
            trading_pair=order.trading_pair,
            client_order_id=order.client_order_id,
            exchange_order_id=venue_id,
            update_timestamp=self._time(),
            new_state=OrderState.OPEN,
        )
        task = self._order_tracker.process_order_update(update)
        if asyncio.isfuture(task) or asyncio.iscoroutine(task):
            await task
        try:
            await self._process_order_row(self._submitted_rows.pop(order.client_order_id))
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
            # The generic base treats TimeoutError as a missing order ID. This is a transport timeout instead.
            raise IOError("Bitfinex cancel outcome unknown; retaining tracking until reconciliation") from error
        self._notification_order(response)
        return True  # terminal state arrives through WS or REST reconciliation

    def _tracked_order_for_row(self, row):
        orders = self._order_tracker.all_fillable_orders
        order = orders.get(str(row[2]))
        if order is None:
            order = next((o for o in orders.values() if o.exchange_order_id == str(row[0])), None)
        if order is not None and row[3] != self._symbols.inverse.get(order.trading_pair):
            raise ValueError("Bitfinex order symbol mismatch")
        return order

    @staticmethod
    def _state_from_row(row):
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
        raise ValueError(f"Unknown Bitfinex order state {status}")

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
        order.update_exchange_order_id(str(row[0]))
        self._submission_unknown.discard(order.client_order_id)
        state = self._state_from_row(row)
        if state in (OrderState.FILLED, OrderState.CANCELED, OrderState.FAILED):
            # Ingest actual fills/fees BEFORE completing or caching a terminal order.
            for trade in await self._all_trade_updates_for_order(order):
                self._order_tracker.process_trade_update(trade)
            self._require_complete_fills(order, self._executed_base(row), state)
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

    async def _request_order_status(self, tracked_order):
        symbol = await self.exchange_symbol_associated_to_pair(trading_pair=tracked_order.trading_pair)
        body = {"id": [int(tracked_order.exchange_order_id)]} if tracked_order.exchange_order_id else {}
        for path in (C.ORDERS, C.HISTORY):
            data = dict(body)
            if not body and path == C.HISTORY:
                data.update(start=int(tracked_order.creation_timestamp * 1000) - 60000, limit=2500)
            rows = await self._api_post(
                path_url=path.format(symbol=symbol), data=data, limit_id=path, is_auth_required=True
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
        raise BitfinexOrderNotFound(f"Order {tracked_order.client_order_id} not found; retaining tracking")

    def _trade_update(self, row, order):
        if len(row) < 11 or row[9] is None:
            return None  # 'te' has no final fee. Wait for 'tu' or REST, never estimate a booked execution.
        if str(row[3]) != order.exchange_order_id:
            raise ValueError("Bitfinex execution order ID mismatch")
        amount, price = abs(Decimal(str(row[4]))), Decimal(str(row[5]))
        fee = TradeFeeBase.new_spot_fee(
            self.trade_fee_schema(),
            order.trade_type,
            flat_fees=[
                TokenAmount(token=utils.hb_currency(row[10] or order.quote_asset), amount=-Decimal(str(row[9])))
            ],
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
        # Never turn transport failures, reconnects or an unresolved CID into a false cancellation/failure.
        success = True
        ds = self._user_stream_tracker.data_source
        epoch = ds.epoch
        for order in list(self._order_tracker.all_updatable_orders.values()):
            try:
                update = await self._request_order_status(order)
                for trade in await self._all_trade_updates_for_order(order):
                    self._order_tracker.process_trade_update(trade)
                self._require_complete_fills(
                    order, Decimal(update.misc_updates["bitfinex_executed_base"]), update.new_state
                )
                task = self._order_tracker.process_order_update(update)
                if asyncio.isfuture(task) or asyncio.iscoroutine(task):
                    await task
            except asyncio.CancelledError:
                raise
            except Exception as error:
                success = False
                self._private_ready = False
                self.logger().warning(f"Bitfinex reconciliation pending for {order.client_order_id}: {error}")
        if success and self._user_snapshots == {"ws", "os"} and ds.authenticated and ds.epoch == epoch:
            self._private_ready = True
        return success

    def _apply_wallets(self, rows, snapshot=False):
        if snapshot:
            self._account_balances.clear()
            self._account_available_balances.clear()
        for row in rows:
            if row[0] != "exchange":
                continue
            currency = utils.hb_currency(row[1])
            self._account_balances[currency] = Decimal(str(row[2]))
            self._account_available_balances[currency] = Decimal(str(row[4])) if row[4] is not None else Decimal("0")
        if snapshot:
            self._balances_initialized = True

    async def _update_balances(self):
        rows = await self._api_post(path_url=C.WALLETS, data={}, is_auth_required=True)
        self._apply_wallets(rows, snapshot=True)

    async def _process_user_event(self, event):
        if isinstance(event, dict):
            if event.get("event") == "bitfinex_authenticated":
                self._user_snapshots.clear()
                self._private_ready = False
            return
        _, kind, data = event[:3]
        if kind in ("ws", "wu"):
            rows = data if kind == "ws" else [data]
            self._apply_wallets(rows, snapshot=kind == "ws")
            if kind == "ws":
                self._user_snapshots.add("ws")
            for row in rows:
                if row[0] == "exchange" and row[4] is None:
                    await self._user_stream_tracker.data_source.request_wallet_calculation(row[1])
        elif kind in ("os", "on", "ou", "oc"):
            for row in data if kind == "os" else [data]:
                await self._process_order_row(row)
            if kind == "os":
                self._user_snapshots.add("os")
        elif kind == "tu":
            order = next(
                (o for o in self._order_tracker.all_fillable_orders.values() if o.exchange_order_id == str(data[3])),
                None,
            )
            if order is not None:
                update = self._trade_update(data, order)
                if update is not None:
                    self._order_tracker.process_trade_update(update)
        if self._user_snapshots == {"ws", "os"} and not self._private_ready:
            if await self._update_order_status():
                self._private_ready = self._user_stream_tracker.data_source.authenticated

    async def _user_stream_event_listener(self):
        async for event in self._iter_user_event_queue():
            try:
                ds = self._user_stream_tracker.data_source
                if event.get("epoch") != ds.epoch or not ds.authenticated:
                    continue
                await self._process_user_event(event["data"])
                if event["epoch"] != ds.epoch or not ds.authenticated:
                    self._private_ready = False
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self._private_ready = False
                self.logger().warning(f"Bitfinex user event reconciliation failed: {error}")
