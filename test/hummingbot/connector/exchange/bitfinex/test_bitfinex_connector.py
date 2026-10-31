import asyncio
import hashlib
import hmac
import unittest
import zlib
from contextlib import asynccontextmanager
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiohttp import web
from bidict import bidict

from hummingbot.connector.exchange.bitfinex import bitfinex_constants as C
from hummingbot.connector.exchange.bitfinex import bitfinex_utils as utils
from hummingbot.connector.exchange.bitfinex.bitfinex_auth import BitfinexAuth
from hummingbot.connector.exchange.bitfinex.bitfinex_exchange import (
    BitfinexAPIError,
    BitfinexExchange,
    BitfinexOrderSubmissionUnknown,
)
from hummingbot.connector.exchange.bitfinex.bitfinex_order_book import (
    BitfinexOrderBook,
    checksum_number,
)
from hummingbot.connector.exchange.bitfinex.bitfinex_stream_utils import (
    SequenceTracker,
    configure,
)
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import OrderState
from hummingbot.core.web_assistant.connections.data_types import RESTMethod, RESTRequest


def order_row(status="ACTIVE", remaining="0.01", original="0.01", cid=123):
    row = [None] * 32
    row[0:9] = [555, None, cid, "tBTCUST", 1700000000000, 1700000001000, remaining, original, "EXCHANGE LIMIT"]
    row[13], row[16], row[17] = status, "60000", "60000"
    return row


def trade_row(fee="0", trade_id=77):
    return [trade_id, "tBTCUST", 1700000001000, 555, "0.01", "60000", "EXCHANGE LIMIT", "60000", 1, fee, "UST", 123]


@asynccontextmanager
async def local_http_api(responses):
    """A real local HTTP transport, without touching Bitfinex or relying on aiohttp-internal mocks."""
    requests = []

    async def handle(request):
        requests.append({"data": await request.text(), "headers": request.headers})
        status, payload = responses.pop(0)
        return web.json_response(payload, status=status)

    app = web.Application()
    app.router.add_post("/{path:.*}", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        with patch.object(C, "PRIVATE_REST_URL", f"http://127.0.0.1:{port}"):
            yield requests
    finally:
        await runner.cleanup()


class AuthTests(unittest.IsolatedAsyncioTestCase):
    async def test_signed_body_is_exact_wire_body(self):
        auth = BitfinexAuth("key", "secret", nonce_provider=lambda: 100)
        request = RESTRequest(RESTMethod.POST, url=C.PRIVATE_REST_URL + C.WALLETS, data={})
        await auth.rest_authenticate(request)
        expected = hmac.new(b"secret", b"/api/v2/auth/r/wallets100{}", hashlib.sha384).hexdigest()
        self.assertEqual(expected, request.headers["bfx-signature"])
        self.assertEqual("{}", request.data)
        self.assertEqual("101", auth.nonce())

    async def test_ws_auth_shares_monotonic_nonce(self):
        auth = BitfinexAuth("key", "secret", nonce_provider=lambda: 100)
        self.assertEqual("100", auth.nonce())
        payload = auth.websocket_payload()
        self.assertEqual("AUTH101", payload["authPayload"])
        self.assertEqual(auth.sign("AUTH101"), payload["authSig"])
        self.assertNotIn("dms", payload)


class BookTests(unittest.TestCase):
    def test_checksum_signed_ask_and_delete(self):
        book = BitfinexOrderBook()
        book.snapshot([[60000, 1, 1.25], [60001, 2, -0.5]])
        expected = zlib.crc32(b"60000:1.25:60001:-0.5")
        self.assertEqual(expected, book.checksum())
        book.update([60000, 0, 1, "future-field"])
        self.assertFalse(book.bids)

    def test_empty_snapshot(self):
        book = BitfinexOrderBook()
        book.snapshot([])
        self.assertTrue(book.initialized)
        self.assertEqual(0, book.checksum())
        self.assertEqual(([], []), book.levels())

    def test_decimal_format_matches_sdk_convention(self):
        for value, expected in [
            ("1.2000", "1.2"),
            ("1000.0", "1000"),
            ("0.000001", "0.000001"),
            ("0.00000012", "1.2e-7"),
            ("-0.5", "-0.5"),
        ]:
            self.assertEqual(expected, checksum_number(value))

    def test_sequence_checks_heartbeats_and_gaps(self):
        sequence = SequenceTracker()
        sequence.check([1, "hb", 10])
        sequence.check([1, "cs", 123, 11])
        with self.assertRaises(ConnectionError):
            sequence.check([1, "hb", 13])

    def test_sequence_missing_or_duplicate(self):
        for messages in [([1, "hb"],), ([1, "hb", 1], [1, "hb", 1])]:
            with self.assertRaises(ConnectionError):
                sequence = SequenceTracker()
                for message in messages:
                    sequence.check(message)

    def test_price_and_symbol_rules(self):
        self.assertEqual("BTC-USDT", utils.trading_pair_from_symbol("tBTCUST"))
        self.assertEqual("AAVE-USDT", utils.trading_pair_from_symbol("tAAVE:UST"))
        self.assertEqual(Decimal("1"), utils.price_quantum(Decimal("60000")))
        self.assertEqual(Decimal("0.00001"), utils.price_quantum(Decimal("0.12345")))
        self.assertEqual(Decimal("1e-8"), utils.price_quantum(Decimal("0.0000012345")))
        self.assertEqual(Decimal("0"), utils.DEFAULT_FEES.maker_percent_fee_decimal)


class ConnectorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.ex = BitfinexExchange("key", "secret", trading_pairs=["BTC-USDT"], trading_required=False)
        self.ex._set_trading_pair_symbol_map(bidict({"tBTCUST": "BTC-USDT"}))
        self.ex.start_tracking_order(
            "123", "555", "BTC-USDT", TradeType.BUY, Decimal("60000"), Decimal("0.01"), OrderType.LIMIT_MAKER
        )
        self.order = self.ex._order_tracker.fetch_order("123")

    async def asyncTearDown(self):
        await asyncio.sleep(0)

    async def test_wallets_only_exchange_and_null_is_zero(self):
        self.ex._apply_wallets([["exchange", "UST", 100, 0, 80], ["margin", "UST", 9999, 0, 9999]], True)
        self.assertEqual(Decimal("100"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("80"), self.ex.get_available_balance("USDT"))
        self.ex._apply_wallets([["exchange", "UST", 100, 0, None]])
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.ex._apply_wallets([], True)
        self.assertEqual(Decimal("0"), self.ex.get_balance("USDT"))

    async def test_actual_fee_zero_cost_and_rebate_sign(self):
        for venue, cost in [("0", "0"), ("-0.12", "0.12"), ("0.12", "-0.12")]:
            update = self.ex._trade_update(trade_row(venue), self.order)
            self.assertEqual(Decimal(cost), update.fee.flat_fees[0].amount)
            self.assertEqual("USDT", update.fee.flat_fees[0].token)

    async def test_te_waits_for_final_fee_and_rest_deduplicates(self):
        self.assertIsNone(self.ex._trade_update(trade_row(None), self.order))
        update = self.ex._trade_update(trade_row("0"), self.order)
        self.ex._order_tracker.process_trade_update(update)
        self.ex._order_tracker.process_trade_update(update)
        self.assertEqual(Decimal("0.01"), self.order.executed_amount_base)
        self.assertEqual(1, len(self.order.order_fills))

    async def test_terminal_row_ingests_fills_before_completion(self):
        self.ex._api_post = AsyncMock(return_value=[trade_row("0")])
        await self.ex._process_order_row(order_row("EXECUTED @ 60000(0.01)", "0"))
        self.assertEqual(OrderState.FILLED, self.order.current_state)
        self.assertEqual(Decimal("0.01"), self.order.executed_amount_base)

    async def test_reconnect_does_not_cancel_existing_orders(self):
        self.order.current_state = OrderState.OPEN
        await self.ex._process_user_event({"event": "bitfinex_authenticated"})
        self.assertEqual(OrderState.OPEN, self.order.current_state)
        self.assertIn("123", self.ex.in_flight_orders)

    async def test_order_poll_network_failure_retains_tracking(self):
        self.order.current_state = OrderState.OPEN
        self.ex._api_post = AsyncMock(side_effect=IOError("offline"))
        self.assertFalse(await self.ex._update_order_status())
        self.assertIn("123", self.ex.in_flight_orders)
        self.assertEqual(OrderState.OPEN, self.order.current_state)

    async def test_rest_history_recovers_terminal_order(self):
        self.ex._api_post = AsyncMock(side_effect=[[], [order_row("CANCELED")]])
        update = await self.ex._request_order_status(self.order)
        self.assertEqual(OrderState.CANCELED, update.new_state)
        self.assertEqual("555", update.exchange_order_id)

    async def test_pending_cid_recovers_venue_id(self):
        self.order.exchange_order_id = None
        self.ex._submission_unknown.add("123")
        self.ex._api_post = AsyncMock(return_value=[order_row()])
        await self.ex._request_order_status(self.order)
        self.assertEqual("555", self.order.exchange_order_id)
        self.assertFalse(self.ex._submission_unknown)

    async def test_ambiguous_submit_remains_pending_without_resending(self):
        self.ex._place_order = AsyncMock(side_effect=BitfinexOrderSubmissionUnknown("timeout"))
        self.assertIsNone(await self.ex._place_order_and_process_update(self.order))
        self.assertEqual(1, self.ex._place_order.await_count)
        self.assertIn("123", self.ex._submission_unknown)
        self.assertIn("123", self.ex.in_flight_orders)

    async def test_submit_fields_post_only_and_sell_sign(self):
        response = [1700000000000, "on-req", None, None, [order_row()], None, "SUCCESS", ""]
        self.ex._api_post = AsyncMock(return_value=response)
        with patch.object(BitfinexExchange, "ready", new_callable=unittest.mock.PropertyMock, return_value=True):
            await self.ex._place_order(
                "123", "BTC-USDT", Decimal("0.01"), TradeType.SELL, OrderType.LIMIT_MAKER, Decimal("60000")
            )
        body = self.ex._api_post.call_args.kwargs["data"]
        self.assertEqual("-0.01", body["amount"])
        self.assertEqual("EXCHANGE LIMIT", body["type"])
        self.assertEqual(4096, body["flags"])
        self.assertEqual(123, body["cid"])

    async def test_submit_http_timeout_is_unknown_and_no_retry(self):
        self.ex._api_post = AsyncMock(side_effect=asyncio.TimeoutError())
        with patch.object(BitfinexExchange, "ready", new_callable=unittest.mock.PropertyMock, return_value=True):
            with self.assertRaises(BitfinexOrderSubmissionUnknown):
                await self.ex._place_order(
                    "123", "BTC-USDT", Decimal("0.01"), TradeType.BUY, OrderType.LIMIT, Decimal("60000")
                )
        self.assertEqual(1, self.ex._api_post.await_count)

    async def test_explicit_rejection_is_not_ambiguous(self):
        with self.assertRaises(BitfinexAPIError):
            self.ex._notification_order([0, "on-req", None, None, None, 10020, "ERROR", "bad order"])
        with self.assertRaises(BitfinexOrderSubmissionUnknown):
            self.ex._notification_order({})

    async def test_cancel_ack_is_asynchronous(self):
        self.ex._api_post = AsyncMock(
            return_value=[0, "oc-req", None, None, order_row("CANCELED"), None, "SUCCESS", ""]
        )
        self.assertTrue(await self.ex._place_cancel("123", self.order))
        self.assertFalse(self.ex.is_cancel_request_in_exchange_synchronous)
        self.assertNotEqual(OrderState.CANCELED, self.order.current_state)

    async def test_empty_book_verified_then_crc_mismatch_invalidates(self):
        ds = self.ex._orderbook_ds
        seq, channels, books = SequenceTracker(), {}, {}
        ds._process_message(
            {"event": "subscribed", "channel": "book", "chanId": 1, "symbol": "tBTCUST"},
            seq,
            channels,
            books,
            ["BTC-USDT"],
        )
        ds._process_message([1, [], 1], seq, channels, books, ["BTC-USDT"])
        ds._process_message([1, "cs", 0, 2], seq, channels, books, ["BTC-USDT"])
        self.assertEqual([], ds._snapshots["BTC-USDT"].content["bids"])
        self.assertFalse(ds.is_ready())
        with self.assertRaises(ConnectionError):
            ds._process_message([1, "cs", 123, 3], seq, channels, books, ["BTC-USDT"])
        self.assertNotIn("BTC-USDT", ds._validated)

    async def test_maintenance_interrupts_stream(self):
        with self.assertRaises(ConnectionError):
            self.ex._orderbook_ds._process_message(
                {"event": "info", "code": 20060}, SequenceTracker(), {}, {}, ["BTC-USDT"]
            )

    async def test_cids_are_numeric_int45_and_unique(self):
        ids = [self.ex._next_client_order_id() for _ in range(100)]
        self.assertEqual(100, len(set(ids)))
        self.assertTrue(all(0 < int(cid) < (1 << 45) for cid in ids))

    async def test_terminal_state_waits_for_rest_fill_visibility(self):
        self.order.current_state = OrderState.OPEN
        self.ex._api_post = AsyncMock(return_value=[])
        with self.assertRaises(IOError):
            await self.ex._process_order_row(order_row("EXECUTED @ 60000(0.01)", "0"))
        self.assertEqual(OrderState.OPEN, self.order.current_state)
        self.assertIn("123", self.ex.in_flight_orders)
        self.ex._api_post = AsyncMock(return_value=[trade_row()])
        await self.ex._process_order_row(order_row("EXECUTED @ 60000(0.01)", "0"))
        self.assertEqual(OrderState.FILLED, self.order.current_state)

    async def test_accepted_order_is_retained_when_fill_poll_times_out(self):
        self.ex._place_order = AsyncMock(return_value=("555", 1700000000))
        self.ex._submitted_rows["123"] = order_row("EXECUTED @ 60000(0.01)", "0")
        self.ex._api_post = AsyncMock(side_effect=asyncio.TimeoutError())
        self.assertEqual("555", await self.ex._place_order_and_process_update(self.order))
        self.assertEqual(OrderState.OPEN, self.order.current_state)
        self.assertIn("123", self.ex.in_flight_orders)

    async def test_unknown_status_does_not_default_to_open(self):
        with self.assertRaises(ValueError):
            self.ex._state_from_row(order_row("FUTURE_UNKNOWN_STATUS"))

    async def test_long_disconnect_never_expires_active_tracking(self):
        self.order.current_state = OrderState.OPEN
        for _ in range(5):
            self.ex._api_post = AsyncMock(side_effect=IOError("offline"))
            await self.ex._update_order_status()
        self.assertIn("123", self.ex._order_tracker.all_updatable_orders)
        self.assertFalse(self.ex._order_tracker.cached_orders)

    async def test_rest_actual_transport_signs_and_preserves_body(self):
        self.ex._auth._nonce_provider = lambda: 100
        async with local_http_api([(200, [])]) as requests:
            self.assertEqual([], await self.ex._api_post(path_url=C.WALLETS, data={}, is_auth_required=True))
            self.assertEqual("{}", requests[0]["data"])
            self.assertEqual("100", requests[0]["headers"]["bfx-nonce"])
            expected = hmac.new(b"secret", b"/api/v2/auth/r/wallets100{}", hashlib.sha384).hexdigest()
            self.assertEqual(expected, requests[0]["headers"]["bfx-signature"])
        await self.ex._web_assistants_factory.close()

    async def test_rest_error_array_and_http_401_are_explicit_errors(self):
        async with local_http_api([(200, ["error", 10100, "auth failed"]), (401, ["error", 10100, "auth failed"])]):
            with self.assertRaises(BitfinexAPIError) as error:
                await self.ex._api_post(path_url=C.WALLETS, data={}, is_auth_required=True)
            self.assertEqual(10100, error.exception.code)
            with self.assertRaises(BitfinexAPIError):
                await self.ex._api_post(path_url=C.WALLETS, data={}, is_auth_required=True)
        await self.ex._web_assistants_factory.close()

    async def test_parallel_private_calls_arrive_in_nonce_order(self):
        self.ex._auth._nonce_provider = lambda: 100
        async with local_http_api([(200, []), (200, [])]) as requests:
            await asyncio.gather(
                *[self.ex._api_post(path_url=C.WALLETS, data={}, is_auth_required=True) for _ in range(2)]
            )
            self.assertEqual(["100", "101"], [request["headers"]["bfx-nonce"] for request in requests])
        await self.ex._web_assistants_factory.close()

    async def test_cancel_timeout_does_not_count_order_as_missing(self):
        self.order.current_state = OrderState.OPEN
        self.ex._api_post = AsyncMock(side_effect=asyncio.TimeoutError())
        for _ in range(4):
            self.assertIsNone(await self.ex._execute_order_cancel(self.order))
        self.assertEqual(OrderState.OPEN, self.order.current_state)
        self.assertIn("123", self.ex.in_flight_orders)
        self.assertFalse(self.ex._order_tracker._order_not_found_records)

    async def test_configure_waits_for_ack_and_checks_status(self):
        ws = SimpleNamespace(
            send=AsyncMock(),
            receive=AsyncMock(
                side_effect=[
                    SimpleNamespace(data={"event": "info", "version": 2}),
                    SimpleNamespace(data={"event": "conf", "status": "OK"}),
                ]
            ),
        )
        await configure(ws, C.WS_FLAGS)
        self.assertEqual(C.WS_FLAGS, ws.send.call_args.args[0].payload["flags"])
        ws.receive = AsyncMock(return_value=SimpleNamespace(data={"event": "conf", "status": "ERROR"}))
        with self.assertRaises(ConnectionError):
            await configure(ws, C.WS_FLAGS)

    async def test_private_auth_failure_does_not_become_ready(self):
        ws = SimpleNamespace(
            receive=AsyncMock(return_value=SimpleNamespace(data={"event": "auth", "status": "FAILED"}))
        )
        with self.assertRaises(ConnectionError):
            await self.ex._user_stream_tracker.data_source._wait_for_auth(ws)
        self.assertFalse(self.ex._private_ready)

    async def test_private_stream_interruption_and_sequence_gap(self):
        ds = self.ex._user_stream_tracker.data_source

        async def messages():
            yield SimpleNamespace(data=[0, "ws", [], 1])
            yield SimpleNamespace(data=[0, "os", [], 3])  # missing packet 2: never mark snapshots ready

        ws = SimpleNamespace(
            connect=AsyncMock(),
            send=AsyncMock(),
            disconnect=AsyncMock(),
            receive=AsyncMock(
                side_effect=[
                    SimpleNamespace(data={"event": "conf", "status": "OK"}),
                    SimpleNamespace(data={"event": "auth", "status": "OK"}),
                ]
            ),
            iter_messages=messages,
        )
        ds._api_factory = SimpleNamespace(get_ws_assistant=AsyncMock(return_value=ws))
        ds._sleep = AsyncMock(side_effect=asyncio.CancelledError())
        output = asyncio.Queue()
        with self.assertRaises(asyncio.CancelledError):
            await ds.listen_for_user_stream(output)
        self.assertFalse(ds.authenticated)
        self.assertFalse(self.ex._private_ready)
        self.assertEqual(2, output.qsize())  # authentication marker + ws, but no os after gap
        self.assertEqual(OrderState.PENDING_CREATE, self.order.current_state)
        self.assertIn("123", self.ex.in_flight_orders)
        ws.disconnect.assert_awaited()

    async def test_user_listener_ignores_previous_connection_generation(self):
        ds = self.ex._user_stream_tracker.data_source
        ds.epoch, ds.authenticated = 2, True

        async def events():
            yield {"epoch": 1, "data": [0, "oc", order_row("CANCELED")]}
            yield {"epoch": 2, "data": {"event": "bitfinex_authenticated"}}

        self.ex._iter_user_event_queue = events
        self.ex._process_user_event = AsyncMock()
        await self.ex._user_stream_event_listener()
        self.ex._process_user_event.assert_awaited_once_with({"event": "bitfinex_authenticated"})

    async def test_wallet_null_requests_calculation(self):
        ds = self.ex._user_stream_tracker.data_source
        ds.request_wallet_calculation = AsyncMock()
        await self.ex._process_user_event([0, "wu", ["exchange", "UST", 100, 0, None]])
        ds.request_wallet_calculation.assert_awaited_once_with("UST")
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))

    async def test_verified_book_readiness_requires_applied_checkpoint(self):
        ds = self.ex._orderbook_ds
        seq, channels, books = SequenceTracker(), {}, {}
        ds._process_message(
            {"event": "subscribed", "channel": "book", "chanId": 1, "symbol": "tBTCUST"},
            seq,
            channels,
            books,
            ["BTC-USDT"],
        )
        ds._process_message([1, [[60000, 1, 1], [60001, 1, -1]], 1], seq, channels, books, ["BTC-USDT"])
        crc = books["BTC-USDT"].checksum()
        ds._process_message([1, "cs", crc, 2], seq, channels, books, ["BTC-USDT"])
        self.assertFalse(ds.is_ready())
        checkpoint = ds._snapshots["BTC-USDT"]
        self.ex.order_books["BTC-USDT"] = SimpleNamespace(snapshot_uid=checkpoint.update_id)
        self.assertTrue(ds.is_ready())
        ds._process_message([1, [60000, 1, 2], 3], seq, channels, books, ["BTC-USDT"])
        self.assertEqual(1.0, ds._snapshots["BTC-USDT"].content["bids"][0][1])  # unpublished delta
        with self.assertRaises(ConnectionError):
            ds._process_message([1, "cs", crc, 4], seq, channels, books, ["BTC-USDT"])
        self.assertFalse(ds.is_ready())

    async def test_connector_discovery_and_secret_prompts(self):
        from hummingbot.client.config.config_helpers import (
            ClientConfigAdapter,
            get_connector_class,
        )

        self.assertIs(BitfinexExchange, get_connector_class("bitfinex"))
        config = ClientConfigAdapter(utils.KEYS)
        for key in ("bitfinex_api_key", "bitfinex_secret_key"):
            self.assertTrue(config.is_secure(key))
            self.assertTrue(await config.get_client_prompt(key))

    async def test_rules_are_filtered_to_exchange_spot_list(self):
        info = [[["BTCUST", [5, None, None, "0.00004", "2000"]], ["BTCF0:USTF0", [5, None, None, "0.00004", "2000"]]]]

        async def get(path_url):
            return info if path_url == C.PAIRS else [["BTCUST"]]

        self.ex._api_get = AsyncMock(side_effect=get)
        result = await self.ex._make_trading_rules_request()
        self.assertEqual(["BTCUST"], [row[0] for row in result[0]])
        rules = await self.ex._format_trading_rules(result)
        self.ex._trading_rules["BTC-USDT"] = rules[0]
        self.assertEqual(Decimal("60000"), self.ex.quantize_order_price("BTC-USDT", Decimal("60000.1")))
