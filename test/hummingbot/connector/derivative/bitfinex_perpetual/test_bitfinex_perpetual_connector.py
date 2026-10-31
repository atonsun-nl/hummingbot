import asyncio
import hashlib
import hmac
import json
import time
import unittest
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, MagicMock, patch

from aiohttp import web
from bidict import bidict
from sqlalchemy import create_engine, event
from sqlalchemy.exc import OperationalError

from hummingbot.client.config.client_config_map import ClientConfigMap, MarketDataCollectionConfigMap
from hummingbot.client.config.config_helpers import ClientConfigAdapter
from hummingbot.client.settings import AllConnectorSettings
from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_constants as C,
)
from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_utils as utils,
)
from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source import (
    BitfinexPerpetualAPIOrderBookDataSource,
)
from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_auth import (
    BitfinexPerpetualAuth,
)
from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_derivative import (
    BitfinexPerpetualDerivative,
)
from hummingbot.connector.derivative.perpetual_budget_checker import (
    PerpetualBudgetChecker,
)
from hummingbot.connector.exchange.bitfinex.bitfinex_exchange import (
    BitfinexAPIError,
    BitfinexOrderNotFound,
    BitfinexOrderSubmissionUnknown,
)
from hummingbot.connector.exchange.bitfinex.bitfinex_stream_utils import SequenceTracker
from hummingbot.connector.markets_recorder import MarketsRecorder
from hummingbot.core.data_type.common import (
    OrderType,
    PositionAction,
    PositionMode,
    PositionSide,
    TradeType,
)
from hummingbot.core.data_type.funding_info import FundingInfo
from hummingbot.core.data_type.in_flight_order import (
    OrderState,
    OrderUpdate,
    PerpetualDerivativeInFlightOrder,
)
from hummingbot.core.data_type.order_candidate import PerpetualOrderCandidate
from hummingbot.core.data_type.trade_fee import (
    AddedToCostTradeFee,
    DeductedFromReturnsTradeFee,
)
from hummingbot.core.event.event_logger import EventLogger
from hummingbot.core.event.events import MarketEvent
from hummingbot.core.web_assistant.connections.data_types import RESTMethod, RESTRequest, WSResponse
from hummingbot.model.funding_payment import FundingPayment
from hummingbot.model.market_state import MarketState
from hummingbot.model.order import Order
from hummingbot.model.sql_connection_manager import SQLConnectionManager, SQLConnectionType


def deriv_order_row(status="ACTIVE", remaining="0.01", original="0.01", cid=123):
    row = [None] * 32
    row[0:9] = [555, None, cid, "tBTCF0:USTF0", 1700000000000, 1700000001000, remaining, original, "LIMIT"]
    row[13], row[16], row[17] = status, "60000", "60000"
    return row


def deriv_trade_row(fee="-0.05", trade_id=77):
    # [ID, PAIR, MTS_CREATE, ORDER_ID, EXEC_AMOUNT, EXEC_PRICE, ORDER_TYPE, ORDER_PRICE, MAKER, FEE, FEE_CURRENCY, CID]
    return [trade_id, "tBTCF0:USTF0", 1700000001000, 555, "0.01", "60000", "LIMIT", "60000", 1, fee, "USTF0", 123]


def deriv_funding_ledger_row(ledger_id, mts, description, amount="-1"):
    return [ledger_id, "USTF0", "margin", mts, None, amount, "100", None, description]


def deriv_position_row(symbol="tBTCF0:USTF0", status="ACTIVE", amount="0.5", base_price="60000", pl="100", lev="10"):
    # [0:SYMBOL, 1:STATUS, 2:AMOUNT, 3:BASE_PRICE, 4:FUNDING, 5:FUNDING_TYPE, 6:PL, 7:PL_PERC,
    # 8:PRICE_LIQ, 9:LEVERAGE, 10:FLAG, 11:POSITION_ID, 12:MTS_CREATE, 13:MTS_UPDATE, 14:PLACEHOLDER, 15:TYPE(1=deriv)]
    row = [None] * 20
    row[0] = symbol
    row[1] = status
    row[2] = amount
    row[3] = base_price
    row[6] = pl
    row[9] = lev
    row[11] = 12345
    row[15] = 1  # derivatives position type
    return row


@asynccontextmanager
async def local_http_api(responses):
    requests = []

    async def handle(request):
        requests.append({"data": await request.text(), "headers": request.headers})
        response = responses.pop(0)
        status, payload = await response(request) if callable(response) else response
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


class PerpetualAuthTests(unittest.IsolatedAsyncioTestCase):
    async def test_signed_body_is_exact_wire_body(self):
        auth = BitfinexPerpetualAuth("key", "secret", nonce_provider=lambda: 100)
        request = RESTRequest(RESTMethod.POST, url=C.PRIVATE_REST_URL + C.WALLETS, data={})
        await auth.rest_authenticate(request)
        expected = hmac.new(b"secret", b"/api/v2/auth/r/wallets100{}", hashlib.sha384).hexdigest()
        self.assertEqual(expected, request.headers["bfx-signature"])
        self.assertEqual("{}", request.data)
        self.assertEqual("101", auth.nonce())

    async def test_ws_auth_shares_monotonic_nonce(self):
        auth = BitfinexPerpetualAuth("key", "secret", nonce_provider=lambda: 100)
        self.assertEqual("100", auth.nonce())
        payload = auth.websocket_payload()
        self.assertEqual("AUTH101", payload["authPayload"])
        self.assertEqual(auth.sign("AUTH101"), payload["authSig"])
        self.assertEqual(["trading", "wallet", "notify"], payload["filter"])


class PerpetualDiscoveryTests(unittest.IsolatedAsyncioTestCase):
    def test_symbol_parsing_and_mapping(self):
        self.assertEqual("BTC-USDT", utils.trading_pair_from_symbol("tBTCF0:USTF0"))
        self.assertEqual("ETH-USDT", utils.trading_pair_from_symbol("tETHF0:USTF0"))
        self.assertEqual("BTC-USDT", utils.trading_pair_from_symbol("BTCF0:USTF0"))
        self.assertEqual("tBTCF0:USTF0", utils.exchange_symbol_from_trading_pair("BTC-USDT"))
        self.assertEqual("tETHF0:USTF0", utils.exchange_symbol_from_trading_pair("ETH-USDT"))

    def test_unsupported_symbols_fail(self):
        with self.assertRaises(ValueError):
            utils.trading_pair_from_symbol("BTCUSD")
        with self.assertRaises(ValueError):
            utils.trading_pair_from_symbol("")

    def test_price_quantum(self):
        self.assertEqual(Decimal("1"), utils.price_quantum("65432"))
        self.assertEqual(Decimal("0.1"), utils.price_quantum("6543.2"))
        self.assertEqual(Decimal("0.0001"), utils.price_quantum("6.5432"))
        self.assertEqual(Decimal("1e-8"), utils.price_quantum("0.00000123"))

    async def test_discovery_filters_futures_correctly(self):
        conn = BitfinexPerpetualDerivative("k", "s", trading_pairs=["BTC-USDT", "ETH-USDT"], trading_required=False)
        info = [
            ["BTCF0:USTF0", [1500, None, None, "0.00004", "100.0"]],
            ["ETHF0:USTF0", [1500, None, None, "0.0008", "1000.0"]],
            ["ETHF0:BTCF0", [1500, None, None, "0.0008", "100.0"]],  # inverse - must exclude
            ["AUSTRALIA200IXF0:USTF0", [1500, None, None, "0.0004", "10.0"]],  # index - must exclude
            ["TESTBTCF0:TESTUSDTF0", [1500, None, None, "0.00004", "100.0"]],  # test - must exclude
        ]
        conn._initialize_trading_pair_symbols_from_exchange_info(info)
        self.assertEqual("BTC-USDT", conn._symbols.get("tBTCF0:USTF0"))
        self.assertEqual("ETH-USDT", conn._symbols.get("tETHF0:USTF0"))
        self.assertNotIn("tETHF0:BTCF0", conn._symbols)
        self.assertNotIn("tAUSTRALIA200IXF0:USTF0", conn._symbols)
        self.assertNotIn("tTESTBTCF0:TESTUSDTF0", conn._symbols)


class PerpetualFundingInfoTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        clock = patch(
            "hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source.time.time",
            return_value=1792875046.0,
        )
        clock.start()
        self.addCleanup(clock.stop)

    def test_rest_status_indexing(self):
        # REST: [symbol, mts, null, deriv_price, spot_price, null, insurance, null, next_funding_evt_mts,
        # next_funding_accrued, next_funding_step, null, current_funding, null, null, mark_price, ...]
        rest_row = [
            "tBTCF0:USTF0",
            1792875046000,
            None,
            80587.5,
            80545.0,
            None,
            60978529.0,
            None,
            1792886400000,
            0.00030869,
            5574,
            None,
            0.00010109,
            None,
            None,
            80552.0,
        ]
        # In REST: spot_price index 4 is spot mid (not composite index).
        # next_funding_evt_mts is index 8, next_funding_accrued is index 9,
        # current_funding is index 12, mark_price is index 15 (BFXCI).
        self.assertEqual(80545.0, rest_row[4])
        self.assertEqual(1792886400000, rest_row[8])
        self.assertEqual(0.00030869, rest_row[9])
        self.assertEqual(0.00010109, rest_row[12])
        self.assertEqual(80552.0, rest_row[15])
        self.assertEqual(1792886400, int(rest_row[8] / 1000))

    async def test_get_funding_info_calls_rest_and_returns_current_funding(self):
        mock_connector = AsyncMock()
        mock_connector.exchange_symbol_associated_to_pair = AsyncMock(return_value="tBTCF0:USTF0")
        rest_row = [
            "tBTCF0:USTF0",
            1792875046000,
            None,
            80587.5,
            80545.0,
            None,
            60978529.0,
            None,
            1792886400000,
            0.00030869,
            5574,
            None,
            0.00010109,
            None,
            None,
            80552.0,
        ]
        mock_connector._api_get = AsyncMock(return_value=[rest_row])
        ds = BitfinexPerpetualAPIOrderBookDataSource(trading_pairs=["BTC-USDT"], connector=mock_connector)

        funding_info = await ds.get_funding_info("BTC-USDT")
        # rate must be CURRENT_FUNDING (row[12]), not accrued (row[9])
        self.assertEqual(Decimal("0.00010109"), funding_info.rate)
        # mark price must be row[15]
        self.assertEqual(Decimal("80552.0"), funding_info.mark_price)
        # index price is NaN (not fabricated from spot mid)
        self.assertTrue(funding_info.index_price.is_nan())
        # next funding event timestamp (row[8] in seconds)
        self.assertEqual(1792886400, funding_info.next_funding_utc_timestamp)

    def test_ws_status_indexing(self):
        # WS payload: [mts, null, deriv_price, spot_price, null, insurance, null, next_funding_evt_mts,
        # next_funding_accrued, next_funding_step, null, current_funding, null, null, mark_price, ...]
        ws_payload = [
            1792875046000,
            None,
            80587.5,
            80545.0,
            None,
            60978529.0,
            None,
            1792886400000,
            0.00030869,
            5574,
            None,
            0.00010109,
            None,
            None,
            80552.0,
        ]
        # In WS: spot_price index 3 is spot mid.
        # next_funding_evt_mts is index 7, next_funding_accrued is index 8,
        # current_funding is index 11, mark_price is index 14.
        self.assertEqual(80545.0, ws_payload[3])
        self.assertEqual(1792886400000, ws_payload[7])
        self.assertEqual(0.00030869, ws_payload[8])
        self.assertEqual(0.00010109, ws_payload[11])
        self.assertEqual(80552.0, ws_payload[14])
        self.assertEqual(1792886400, int(ws_payload[7] / 1000))

    def test_process_message_status_channel_uses_current_funding(self):
        mock_connector = AsyncMock()
        ds = BitfinexPerpetualAPIOrderBookDataSource(trading_pairs=["BTC-USDT"], connector=mock_connector)
        channels = {42: ("status", "BTC-USDT")}
        ws_payload = [
            1792875046000,
            None,
            80587.5,
            80545.0,
            None,
            60978529.0,
            None,
            1792886400000,
            0.00030869,
            5574,
            None,
            0.00010109,
            None,
            None,
            80552.0,
        ]
        msg = [42, ws_payload]
        seq = unittest.mock.Mock()
        ds._process_message(msg, seq, channels, {}, ["BTC-USDT"])

        queue = ds._message_queue[ds._funding_info_messages_queue_key]
        self.assertEqual(1, queue.qsize())
        update = queue.get_nowait()
        self.assertEqual("BTC-USDT", update.trading_pair)
        self.assertEqual(Decimal("0.00010109"), update.rate)
        self.assertEqual(Decimal("80552.0"), update.mark_price)
        self.assertTrue(update.index_price.is_nan())
        self.assertEqual(1792886400, update.next_funding_utc_timestamp)

    async def test_invalid_rest_funding_values_are_not_initialized(self):
        connector = AsyncMock()
        connector.exchange_symbol_associated_to_pair = AsyncMock(return_value="tBTCF0:USTF0")
        ds = BitfinexPerpetualAPIOrderBookDataSource(["BTC-USDT"], connector)
        valid = [None] * 16
        valid[0], valid[8], valid[12], valid[15] = "tBTCF0:USTF0", (int(time.time()) + 3600) * 1000, "0", "60000"
        for index, value in (
            (15, None),
            (15, "NaN"),
            (15, "Infinity"),
            (15, 0),
            (15, -1),
            (12, None),
            (12, "NaN"),
            (12, "-Infinity"),
            (8, None),
            (8, 0),
            (8, int(time.time() - 1) * 1000),
            (0, "tETHF0:USTF0"),
        ):
            with self.subTest(index=index, value=value):
                row = list(valid)
                row[index] = value
                connector._api_get = AsyncMock(return_value=[row])
                with self.assertRaises(IOError):
                    await ds.get_funding_info("BTC-USDT")
        connector._api_get = AsyncMock(return_value=[valid])
        self.assertEqual(Decimal("0"), (await ds.get_funding_info("BTC-USDT")).rate)
        valid[12] = "-0.0001"
        self.assertEqual(Decimal("-0.0001"), (await ds.get_funding_info("BTC-USDT")).rate)


class PerpetualConnectorTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.ex = BitfinexPerpetualDerivative(
            bitfinex_perpetual_api_key="key",
            bitfinex_perpetual_secret_key="secret",
            trading_pairs=["BTC-USDT"],
            trading_required=True,
        )
        self.ex._set_trading_pair_symbol_map(bidict({"tBTCF0:USTF0": "BTC-USDT"}))
        self.ex._max_leverage["BTC-USDT"] = 100
        self.ex._apply_wallets([["margin", "USTF0", "1000.0", 0, "1000.0"]], snapshot=True)
        self.order = PerpetualDerivativeInFlightOrder(
            client_order_id="123",
            exchange_order_id="555",
            trading_pair="BTC-USDT",
            order_type=OrderType.LIMIT,
            trade_type=TradeType.BUY,
            amount=Decimal("0.01"),
            price=Decimal("60000"),
            creation_timestamp=1700000000.0,
            leverage=10,
            position=PositionAction.OPEN,
        )
        self.ex._order_tracker.start_tracking_order(self.order)

    def _start_funding_recorder(self, exchange=None, manager=None):
        if manager is None:
            engine = create_engine("sqlite:///:memory:")
            self.addCleanup(engine.dispose)
            with patch("hummingbot.model.sql_connection_manager.create_engine", return_value=engine):
                manager = SQLConnectionManager(ClientConfigAdapter(ClientConfigMap()), SQLConnectionType.TRADE_FILLS)
        previous_recorder = MarketsRecorder._shared_instance
        self.addCleanup(setattr, MarketsRecorder, "_shared_instance", previous_recorder)
        recorder = MarketsRecorder(
            sql=manager,
            markets=[exchange or self.ex],
            config_file_path="funding_test.yml",
            strategy_name="funding_test",
            market_data_collection=MarketDataCollectionConfigMap(market_data_collection_enabled=False),
        )
        recorder.start()
        self.addCleanup(recorder.stop)
        return manager, recorder

    async def test_supported_position_modes(self):
        self.assertEqual([PositionMode.ONEWAY], self.ex.supported_position_modes())
        self.assertEqual("USDT", self.ex.get_buy_collateral_token("BTC-USDT"))
        self.assertEqual("USDT", self.ex.get_sell_collateral_token("BTC-USDT"))
        success, _ = await self.ex._trading_pair_position_mode_set(PositionMode.ONEWAY, "BTC-USDT")
        self.assertTrue(success)
        success, _ = await self.ex._trading_pair_position_mode_set(PositionMode.HEDGE, "BTC-USDT")
        self.assertFalse(success)

    async def test_set_leverage(self):
        success, _ = await self.ex._set_trading_pair_leverage("BTC-USDT", 25)
        self.assertTrue(success)
        self.assertEqual(25, self.ex.get_leverage("BTC-USDT"))
        success, _ = await self.ex._set_trading_pair_leverage("BTC-USDT", 150)
        self.assertFalse(success)

    async def test_format_trading_rules_sets_max_leverage_and_caps(self):
        exchange_info = [
            ["BTCF0:USTF0", [1562164542332, None, None, "0.001", "100.0", None, None, None, "0.05", "0.025"]],
        ]
        rules = await self.ex._format_trading_rules(exchange_info)
        self.assertEqual(1, len(rules))
        self.assertEqual(20, self.ex._max_leverage.get("BTC-USDT"))

        success, _ = await self.ex._set_trading_pair_leverage("BTC-USDT", 20)
        self.assertTrue(success)
        self.assertEqual(20, self.ex.get_leverage("BTC-USDT"))

        success, _ = await self.ex._set_trading_pair_leverage("BTC-USDT", 25)
        self.assertFalse(success)
        self.assertEqual(20, self.ex.get_leverage("BTC-USDT"))

    async def test_leverage_uses_fraction_at_index_eight_independent_of_first_trade(self):
        for first_trade in (None, 1562164542332):
            for margin, expected in (("0.01", 100), ("0.05", 20), ("0.03", 33), ("1", 1)):
                with self.subTest(first_trade=first_trade, margin=margin):
                    rows = [
                        ["BTCF0:USTF0", [first_trade, None, None, "0.00004", "100", None, None, None, margin, "0.005"]]
                    ]
                    rules = await self.ex._format_trading_rules(rows)
                    self.assertEqual(1, len(rules))
                    self.assertEqual(expected, self.ex._max_leverage["BTC-USDT"])
                    self.assertTrue((await self.ex._set_trading_pair_leverage("BTC-USDT", expected))[0])
                    self.assertFalse((await self.ex._set_trading_pair_leverage("BTC-USDT", expected + 1))[0])

    async def test_invalid_initial_margin_cannot_reuse_previous_leverage_limit(self):
        for margin in (None, "0", "-0.01", "NaN", "Infinity", "1.1", "invalid"):
            with self.subTest(margin=margin):
                self.ex._max_leverage["BTC-USDT"] = 100
                rows = [
                    ["BTCF0:USTF0", [1562164542332, None, None, "0.00004", "100", None, None, None, margin, "0.005"]]
                ]
                self.assertEqual([], await self.ex._format_trading_rules(rows))
                self.assertNotIn("BTC-USDT", self.ex._max_leverage)
                self.assertFalse((await self.ex._set_trading_pair_leverage("BTC-USDT", 1))[0])

    async def test_submit_open_buy_limit(self):
        response = [1700000000000, "on-req", None, None, [deriv_order_row()], None, "SUCCESS", ""]
        self.ex._api_post = AsyncMock(return_value=response)
        await self.ex._set_trading_pair_leverage("BTC-USDT", 10)
        with patch.object(
            BitfinexPerpetualDerivative, "ready", new_callable=unittest.mock.PropertyMock, return_value=True
        ):
            await self.ex._place_order(
                "123",
                "BTC-USDT",
                Decimal("0.01"),
                TradeType.BUY,
                OrderType.LIMIT,
                Decimal("60000"),
                position_action=PositionAction.OPEN,
            )
        body = self.ex._api_post.call_args.kwargs["data"]
        self.assertEqual("0.01", body["amount"])
        self.assertEqual("LIMIT", body["type"])
        self.assertNotIn("flags", body)
        self.assertEqual(123, body["cid"])
        self.assertEqual(10, body["lev"])

    async def test_submit_close_sell_limit_maker_flags(self):
        response = [1700000000000, "on-req", None, None, [deriv_order_row()], None, "SUCCESS", ""]
        self.ex._api_post = AsyncMock(return_value=response)
        with patch.object(BitfinexPerpetualDerivative, "_is_user_stream_initialized", return_value=True):
            await self.ex._place_order(
                "123",
                "BTC-USDT",
                Decimal("0.01"),
                TradeType.SELL,
                OrderType.LIMIT_MAKER,
                Decimal("60000"),
                position_action=PositionAction.CLOSE,
            )
        body = self.ex._api_post.call_args.kwargs["data"]
        self.assertEqual("-0.01", body["amount"])
        self.assertEqual("LIMIT", body["type"])
        # post-only (4096) + reduce-only (1024) = 5120
        self.assertEqual(5120, body["flags"])

    async def test_submit_close_market_reduce_only_flag(self):
        response = [1700000000000, "on-req", None, None, [deriv_order_row()], None, "SUCCESS", ""]
        self.ex._api_post = AsyncMock(return_value=response)
        with patch.object(BitfinexPerpetualDerivative, "_is_user_stream_initialized", return_value=True):
            await self.ex._place_order(
                "123",
                "BTC-USDT",
                Decimal("0.01"),
                TradeType.SELL,
                OrderType.MARKET,
                Decimal("60000"),
                position_action=PositionAction.CLOSE,
            )
        body = self.ex._api_post.call_args.kwargs["data"]
        self.assertEqual("MARKET", body["type"])
        self.assertEqual("0", body["price"])
        self.assertEqual(1024, body["flags"])

    async def test_close_order_succeeds_when_public_stream_not_ready(self):
        # Spec §6: when public stream degrades (ready=False), CLOSE is allowed if private stream is healthy
        response = [1700000000000, "on-req", None, None, [deriv_order_row()], None, "SUCCESS", ""]
        self.ex._api_post = AsyncMock(return_value=response)
        with (
            patch.object(
                BitfinexPerpetualDerivative, "ready", new_callable=unittest.mock.PropertyMock, return_value=False
            ),
            patch.object(BitfinexPerpetualDerivative, "_is_user_stream_initialized", return_value=True),
        ):
            # CLOSE succeeds
            await self.ex._place_order(
                "123",
                "BTC-USDT",
                Decimal("0.01"),
                TradeType.SELL,
                OrderType.LIMIT,
                Decimal("60000"),
                position_action=PositionAction.CLOSE,
            )
            # OPEN fails
            with self.assertRaises(BitfinexAPIError) as ctx:
                await self.ex._place_order(
                    "124",
                    "BTC-USDT",
                    Decimal("0.01"),
                    TradeType.BUY,
                    OrderType.LIMIT,
                    Decimal("60000"),
                    position_action=PositionAction.OPEN,
                )
            self.assertIn("not synchronized", str(ctx.exception))

    async def test_close_order_blocked_when_private_stream_degraded(self):
        # Spec §6: if private stream degrades, CLOSE is also blocked
        with patch.object(BitfinexPerpetualDerivative, "_is_user_stream_initialized", return_value=False):
            with self.assertRaises(BitfinexAPIError) as ctx:
                await self.ex._place_order(
                    "123",
                    "BTC-USDT",
                    Decimal("0.01"),
                    TradeType.SELL,
                    OrderType.LIMIT,
                    Decimal("60000"),
                    position_action=PositionAction.CLOSE,
                )
            self.assertIn("private stream is not ready", str(ctx.exception))

    async def test_ambiguous_submit_remains_pending(self):
        self._start_funding_recorder()
        self.order.exchange_order_id = None
        self.ex._place_order = AsyncMock(side_effect=BitfinexOrderSubmissionUnknown("timeout"))
        self.assertIsNone(await self.ex._place_order_and_process_update(self.order))
        self.assertEqual(1, self.ex._place_order.await_count)
        self.assertIn("123", self.ex._submission_unknown)
        self.assertIn("123", self.ex.in_flight_orders)

    async def test_ws_execution_before_rest_timeout_does_not_leave_unresolved_cid(self):
        self._start_funding_recorder()
        self.order.exchange_order_id = None
        submitting, release = asyncio.Event(), asyncio.Event()

        async def request(path_url, **kwargs):
            if path_url == C.SUBMIT:
                submitting.set()
                await release.wait()
                raise asyncio.TimeoutError()
            return [deriv_trade_row()]

        self.ex._api_post = AsyncMock(side_effect=request)
        with patch.object(
            BitfinexPerpetualDerivative, "ready", new_callable=unittest.mock.PropertyMock, return_value=True
        ):
            pending = asyncio.create_task(self.ex._place_order_and_process_update(self.order))
            try:
                await asyncio.wait_for(submitting.wait(), 1)
                await self.ex._process_user_event([0, "oc", deriv_order_row(status="EXECUTED", remaining="0")])
                self.assertEqual(OrderState.FILLED, self.order.current_state)
                self.assertNotIn("123", self.ex._order_tracker.all_updatable_orders)
                release.set()
                self.assertEqual("555", await asyncio.wait_for(pending, 1))
            finally:
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
        self.assertEqual(Decimal("0.01"), self.order.executed_amount_base)
        self.assertNotIn("123", self.ex._submission_unknown)
        self.assertTrue(await self.ex._update_order_status())
        self.assertTrue(self.ex.status_dict["no_unresolved_submissions"])

    async def test_ws_open_confirmation_before_ambiguous_rest_result_is_retained(self):
        self._start_funding_recorder()
        self.order.exchange_order_id = None

        async def confirm_then_fail(*args, **kwargs):
            await self.ex._process_user_event([0, "on", deriv_order_row()])
            raise BitfinexOrderSubmissionUnknown("ACK lost")

        self.ex._place_order = AsyncMock(side_effect=confirm_then_fail)
        self.assertEqual("555", await self.ex._place_order_and_process_update(self.order))
        self.assertEqual(OrderState.OPEN, self.order.current_state)
        self.assertNotIn("123", self.ex._submission_unknown)

    async def test_native_status_polling_reaches_account_updates_without_time_endpoint(self):
        self.ex._update_balances = AsyncMock()
        self.ex._update_positions = AsyncMock()
        self.ex._update_order_status = AsyncMock()
        self.ex._time_synchronizer.update_server_time_offset_with_time_provider = AsyncMock()
        self.ex._poll_notifier.set()
        pending = asyncio.create_task(self.ex._status_polling_loop())
        try:
            async with asyncio.timeout(1):
                while not self.ex._update_order_status.await_count:
                    await asyncio.sleep(0)
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
        self.ex._update_balances.assert_awaited_once()
        self.ex._update_positions.assert_awaited_once()
        self.ex._update_order_status.assert_awaited_once()
        self.ex._time_synchronizer.update_server_time_offset_with_time_provider.assert_not_awaited()

    async def test_reconnect_clears_snapshots_before_queued_authentication_is_processed(self):
        ds = self.ex._user_stream_tracker.data_source
        self.ex._order_tracker.stop_tracking_order("123")
        self.ex._user_snapshots.update({"ws", "os", "ps"})
        self.ex._private_ready = True
        ds.epoch, ds.authenticated = 4, True
        output = asyncio.Queue()
        ws = AsyncMock()
        ws.last_recv_time = time.time()
        ws.receive.side_effect = [
            WSResponse({"event": "conf", "status": "OK"}),
            WSResponse({"event": "auth", "status": "OK"}),
        ]

        async def messages():
            await asyncio.Event().wait()
            yield  # Keep the authenticated stream open while its queue is not consumed.

        ws.iter_messages = messages
        with patch.object(ds._api_factory, "get_ws_assistant", AsyncMock(return_value=ws)):
            pending = asyncio.create_task(ds.listen_for_user_stream(output))
            try:
                authentication = await asyncio.wait_for(output.get(), 2)
                self.assertEqual(5, ds.epoch)
                self.assertTrue(ds.authenticated)
                self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
                self.assertIn("USDT", self.ex._unknown_available)
                self.assertEqual(set(), self.ex._user_snapshots)
                self.assertTrue(await self.ex._update_order_status())
                self.assertFalse(self.ex._private_ready)
                self.assertFalse(self.ex._is_user_stream_initialized())

                await self.ex._process_user_event(authentication["data"])
                self.ex._api_post = AsyncMock(return_value=[])
                for kind in ("ws", "os"):
                    await self.ex._process_user_event([0, kind, []])
                    self.assertFalse(self.ex._is_user_stream_initialized())
                await self.ex._process_user_event([0, "ps", []])
                self.assertTrue(self.ex._is_user_stream_initialized())
            finally:
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)

    async def test_old_os_handler_cannot_mark_new_connection_snapshot_complete(self):
        ds = self.ex._user_stream_tracker.data_source
        started, release = asyncio.Event(), asyncio.Event()

        async def delayed_row(row):
            started.set()
            await release.wait()

        self.ex._process_order_row = AsyncMock(side_effect=delayed_row)
        pending = asyncio.create_task(self.ex._process_user_event([0, "os", [deriv_order_row()]]))
        try:
            await asyncio.wait_for(started.wait(), 1)
            ds.epoch += 1
            self.ex._user_snapshots.clear()
            ds.authenticated = True
            release.set()
            await asyncio.wait_for(pending, 1)
            self.assertEqual(set(), self.ex._user_snapshots)
            self.assertFalse(self.ex._private_ready)
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)

    async def test_old_reconciliation_cannot_ready_new_authenticated_connection(self):
        ds = self.ex._user_stream_tracker.data_source
        ds.authenticated = True
        self.ex._user_snapshots.update({"ws", "os"})
        started, release = asyncio.Event(), asyncio.Event()
        self.ex._update_order_status = AsyncMock(return_value=True)

        async def delayed_positions():
            started.set()
            await release.wait()
            return True

        self.ex._update_positions = AsyncMock(side_effect=delayed_positions)
        pending = asyncio.create_task(self.ex._process_user_event([0, "ps", []]))
        try:
            await asyncio.wait_for(started.wait(), 1)
            ds.epoch += 1
            self.ex._user_snapshots.clear()
            release.set()
            await asyncio.wait_for(pending, 1)
            self.assertFalse(self.ex._private_ready)
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)

    async def test_pending_order_is_committed_before_wire_send_and_restored_without_resubmit(self):
        self.order.exchange_order_id = None
        config = ClientConfigAdapter(ClientConfigMap())
        with TemporaryDirectory() as task_temp:
            db_path = str(Path(task_temp) / "pending.sqlite")
            manager = SQLConnectionManager(config, SQLConnectionType.TRADE_FILLS, db_path=db_path)
            _, recorder = self._start_funding_recorder(manager=manager)
            states_at_submit = []

            async def accept_without_ack(request):
                with manager.get_new_session() as session:
                    state = session.query(MarketState).one_or_none()
                    states_at_submit.append(state.saved_state if state is not None else {})
                return 504, {"message": "ACK lost"}

            try:
                async with local_http_api([accept_without_ack]) as requests, asyncio.timeout(3):
                    with patch.object(
                        BitfinexPerpetualDerivative, "ready", new_callable=unittest.mock.PropertyMock, return_value=True
                    ):
                        self.assertIsNone(await self.ex._place_order_and_process_update(self.order))
                    self.assertEqual(1, len(requests))
                    self.assertEqual(123, json.loads(requests[0]["data"])["cid"])
                    state = states_at_submit[0]["123"]
                    self.assertIsNone(state["exchange_order_id"])
                    self.assertEqual("10", state["leverage"])
                    self.assertEqual(PositionAction.OPEN.value, state["position"])
                    self.assertEqual("0.01", state["amount"])
            finally:
                recorder.stop()
                manager.engine.dispose()
                await self.ex._web_assistants_factory.close()

            reopened = SQLConnectionManager(config, SQLConnectionType.TRADE_FILLS, db_path=db_path)
            restarted = BitfinexPerpetualDerivative("key", "secret", trading_pairs=["BTC-USDT"])
            restarted._set_trading_pair_symbol_map(bidict({"tBTCF0:USTF0": "BTC-USDT"}))
            _, restored_recorder = self._start_funding_recorder(exchange=restarted, manager=reopened)
            try:
                restored_recorder.restore_market_states("funding_test.yml", restarted)
                restored = restarted.in_flight_orders["123"]
                self.assertEqual(10, restored.leverage)
                self.assertEqual(PositionAction.OPEN, restored.position)
                self.assertEqual(OrderState.PENDING_CREATE, restored.current_state)
                self.assertFalse(restarted.status_dict["no_unresolved_submissions"])
                restarted._api_post = AsyncMock()
                await restarted._process_user_event([0, "os", [deriv_order_row()]])
                self.assertEqual("555", restored.exchange_order_id)
                self.assertEqual(OrderState.OPEN, restored.current_state)
                self.assertTrue(restarted.status_dict["no_unresolved_submissions"])
                restarted._api_post.assert_not_awaited()
            finally:
                restored_recorder.stop()
                reopened.engine.dispose()

    async def test_failed_pending_checkpoint_prevents_submit(self):
        manager, _ = self._start_funding_recorder()
        self.ex._place_order = AsyncMock()

        def fail_commit(connection):
            raise OperationalError("COMMIT", {}, RuntimeError("disk unavailable"))

        event.listen(manager.engine, "commit", fail_commit)
        try:
            with self.assertRaisesRegex(IOError, "not saved"):
                await self.ex._place_order_and_process_update(self.order)
        finally:
            event.remove(manager.engine, "commit", fail_commit)
        self.ex._place_order.assert_not_awaited()

    async def test_terminal_without_created_overwrites_pending_checkpoint_and_stays_closed_after_restart(self):
        pending_state = self.order.to_json()
        pending_state["exchange_order_id"] = None
        config = ClientConfigAdapter(ClientConfigMap())
        for source in ("ws", "rest", "cancel_ack", "ws_rejected", "rest_rejected"):
            with self.subTest(source=source), TemporaryDirectory() as task_temp:
                db_path = str(Path(task_temp) / "canceled.sqlite")
                manager = SQLConnectionManager(config, SQLConnectionType.TRADE_FILLS, db_path=db_path)
                exchange = BitfinexPerpetualDerivative("key", "secret", trading_pairs=["BTC-USDT"])
                exchange._set_trading_pair_symbol_map(bidict({"tBTCF0:USTF0": "BTC-USDT"}))
                exchange.restore_tracking_states({"123": pending_state})
                _, recorder = self._start_funding_recorder(exchange=exchange, manager=manager)
                created = EventLogger()
                exchange.add_listener(MarketEvent.BuyOrderCreated, created)
                rejected = source.endswith("rejected")
                terminal_row = deriv_order_row(status="RSN_REJECT" if rejected else "CANCELED")

                async def request(path_url, **kwargs):
                    if path_url == C.CANCEL:
                        return [1700000001000, "oc-req", None, None, [terminal_row], None, "SUCCESS", ""]
                    if path_url == C.HISTORY.format(symbol="tBTCF0:USTF0"):
                        return [terminal_row]
                    return []

                exchange._api_post = AsyncMock(side_effect=request)
                try:
                    await exchange._persist_tracking_state()
                    if source.startswith("rest"):
                        self.assertTrue(await exchange._update_order_status())
                    else:
                        if source == "cancel_ack":
                            self.assertEqual(
                                "123", await exchange._execute_order_cancel(exchange.in_flight_orders["123"])
                            )
                            self.assertEqual(OrderState.PENDING_CANCEL, exchange.in_flight_orders["123"].current_state)
                        await exchange._process_user_event([0, "oc", terminal_row])
                    self.assertEqual(0, len(created.event_log))
                    self.assertNotIn("123", exchange.in_flight_orders)
                    self.assertNotIn("123", exchange._submission_unknown)
                    with manager.get_new_session() as session:
                        self.assertIsNone(session.query(Order).filter(Order.id == "123").one_or_none())
                        stored = session.query(MarketState).one().saved_state
                        if rejected:
                            self.assertEqual({}, stored)
                        else:
                            self.assertEqual(str(OrderState.CANCELED.value), stored["123"]["last_state"])
                            self.assertEqual("555", stored["123"]["exchange_order_id"])
                finally:
                    recorder.stop()
                    manager.engine.dispose()

                reopened = SQLConnectionManager(config, SQLConnectionType.TRADE_FILLS, db_path=db_path)
                restarted = BitfinexPerpetualDerivative("key", "secret", trading_pairs=["BTC-USDT"])
                _, restored_recorder = self._start_funding_recorder(exchange=restarted, manager=reopened)
                try:
                    restored_recorder.restore_market_states("funding_test.yml", restarted)
                    self.assertEqual({}, restarted.in_flight_orders)
                    self.assertEqual({}, restarted._order_tracker.lost_orders)
                    self.assertEqual(set(), restarted._submission_unknown)
                finally:
                    restored_recorder.stop()
                    reopened.engine.dispose()

    async def test_missing_pending_checkpoint_ack_prevents_submit(self):
        self.ex._place_order = AsyncMock()
        with patch.object(C, "ORDER_STATE_RECORDING_TIMEOUT", 0.01):
            with self.assertRaises(asyncio.TimeoutError):
                await self.ex._place_order_and_process_update(self.order)
        self.ex._place_order.assert_not_awaited()

    async def test_native_pre_submit_failure_does_not_create_false_lost_order_checkpoint(self):
        self.order.exchange_order_id = None
        manager, _ = self._start_funding_recorder()
        await self.ex._order_tracker.process_order_update(
            OrderUpdate("BTC-USDT", 1700000001.0, OrderState.FAILED, "123")
        )
        self.assertEqual(OrderState.FAILED, self.order.current_state)
        self.assertNotIn("123", self.ex.in_flight_orders)
        with manager.get_new_session() as session:
            self.assertIsNone(session.query(MarketState).one_or_none())

    async def test_successful_rest_ack_cannot_reopen_ws_completed_order(self):
        for side in (TradeType.BUY, TradeType.SELL):
            for ack_status in ("ACTIVE", "EXECUTED"):
                with self.subTest(side=side, ack_status=ack_status):
                    exchange = BitfinexPerpetualDerivative("key", "secret", trading_pairs=["BTC-USDT"])
                    exchange._set_trading_pair_symbol_map(bidict({"tBTCF0:USTF0": "BTC-USDT"}))
                    exchange._max_leverage["BTC-USDT"] = 100
                    exchange._apply_wallets([["margin", "USTF0", "1000", 0, "1000"]], snapshot=True)
                    order = PerpetualDerivativeInFlightOrder(
                        "123",
                        "BTC-USDT",
                        OrderType.LIMIT,
                        side,
                        Decimal("0.01"),
                        1700000000.0,
                        price=Decimal("60000"),
                        leverage=10,
                        position=PositionAction.OPEN,
                    )
                    exchange._order_tracker.start_tracking_order(order)
                    _, recorder = self._start_funding_recorder(exchange=exchange)
                    completed = EventLogger()
                    tag = MarketEvent.BuyOrderCompleted if side is TradeType.BUY else MarketEvent.SellOrderCompleted
                    exchange.add_listener(tag, completed)
                    submitting, release = asyncio.Event(), asyncio.Event()

                    async def request(path_url, **kwargs):
                        if path_url == C.SUBMIT:
                            submitting.set()
                            await release.wait()
                            return [
                                1700000000000,
                                "on-req",
                                None,
                                None,
                                [
                                    deriv_order_row(
                                        status=ack_status, remaining="0" if ack_status == "EXECUTED" else "0.01"
                                    )
                                ],
                                None,
                                "SUCCESS",
                                "",
                            ]
                        return [deriv_trade_row()]

                    exchange._api_post = AsyncMock(side_effect=request)
                    with patch.object(
                        BitfinexPerpetualDerivative, "ready", new_callable=unittest.mock.PropertyMock, return_value=True
                    ):
                        pending = asyncio.create_task(exchange._place_order_and_process_update(order))
                        try:
                            await asyncio.wait_for(submitting.wait(), 1)
                            await exchange._process_user_event(
                                [0, "oc", deriv_order_row(status="EXECUTED", remaining="0")]
                            )
                            self.assertEqual(1, len(completed.event_log))
                            release.set()
                            self.assertEqual("555", await asyncio.wait_for(pending, 1))
                            self.assertEqual(OrderState.FILLED, order.current_state)
                            self.assertNotIn("123", exchange.in_flight_orders)
                            self.assertEqual(1, len(completed.event_log))
                            await exchange._process_user_event(
                                [0, "oc", deriv_order_row(status="EXECUTED", remaining="0")]
                            )
                            self.assertEqual(1, len(completed.event_log))
                        finally:
                            pending.cancel()
                            await asyncio.gather(pending, return_exceptions=True)
                            recorder.stop()

    async def test_second_submit_is_blocked_after_first_loses_ack_while_waiting_for_private_lock(self):
        self.order.exchange_order_id = None
        self._start_funding_recorder()
        second = PerpetualDerivativeInFlightOrder(
            "124",
            "BTC-USDT",
            OrderType.LIMIT,
            TradeType.BUY,
            Decimal("0.01"),
            1700000000.0,
            price=Decimal("60000"),
            leverage=10,
            position=PositionAction.OPEN,
        )
        self.ex._order_tracker.start_tracking_order(second)
        received, release = asyncio.Event(), asyncio.Event()

        async def first_request(request):
            received.set()
            await release.wait()
            return 504, {"message": "ACK lost"}

        async with local_http_api([first_request]) as requests:
            with patch.object(
                BitfinexPerpetualDerivative,
                "ready",
                new_callable=unittest.mock.PropertyMock,
                side_effect=lambda: not self.ex._submission_unknown,
            ):
                first_task = asyncio.create_task(self.ex._place_order_and_process_update(self.order))
                second_task = None
                try:
                    await asyncio.wait_for(received.wait(), 1)
                    second_task = asyncio.create_task(self.ex._place_order_and_process_update(second))
                    async with asyncio.timeout(1):
                        while not self.ex._private_request_lock._waiters:
                            await asyncio.sleep(0)
                    release.set()
                    results = await asyncio.wait_for(asyncio.gather(first_task, second_task, return_exceptions=True), 2)
                    self.assertIsNone(results[0])
                    self.assertIsNone(results[1])
                    self.assertEqual(OrderState.FAILED, second.current_state)
                    self.assertEqual(1, len(requests))
                    self.assertEqual({"123"}, self.ex._submission_unknown)
                finally:
                    release.set()
                    tasks = [task for task in (first_task, second_task) if task is not None]
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    await self.ex._web_assistants_factory.close()

    async def test_submit_readiness_is_checked_after_throttler_wait(self):
        throttling, release = asyncio.Event(), asyncio.Event()
        allowed = True

        @asynccontextmanager
        async def delayed_slot(limit_id):
            throttling.set()
            await release.wait()
            yield

        async with local_http_api([]) as requests:
            with (
                patch.object(self.ex._throttler, "execute_task", side_effect=delayed_slot),
                patch.object(
                    BitfinexPerpetualDerivative,
                    "ready",
                    new_callable=unittest.mock.PropertyMock,
                    side_effect=lambda: allowed,
                ),
            ):
                pending = asyncio.create_task(
                    self.ex._place_order(
                        "123",
                        "BTC-USDT",
                        Decimal("0.01"),
                        TradeType.BUY,
                        OrderType.LIMIT,
                        Decimal("60000"),
                        position_action=PositionAction.OPEN,
                    )
                )
                try:
                    await asyncio.wait_for(throttling.wait(), 1)
                    allowed = False
                    release.set()
                    with self.assertRaises(BitfinexAPIError):
                        await asyncio.wait_for(pending, 1)
                    self.assertEqual([], requests)
                finally:
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)
                    await self.ex._web_assistants_factory.close()

    async def test_protective_close_remains_allowed_at_wire_when_open_readiness_is_false(self):
        response = [1700000000000, "on-req", None, None, [deriv_order_row()], None, "SUCCESS", ""]
        async with local_http_api([(200, response)]) as requests:
            try:
                with (
                    patch.object(
                        BitfinexPerpetualDerivative,
                        "ready",
                        new_callable=unittest.mock.PropertyMock,
                        return_value=False,
                    ),
                    patch.object(self.ex, "_is_user_stream_initialized", return_value=True),
                ):
                    venue_id, _ = await self.ex._place_order(
                        "123",
                        "BTC-USDT",
                        Decimal("0.01"),
                        TradeType.SELL,
                        OrderType.LIMIT,
                        Decimal("60000"),
                        position_action=PositionAction.CLOSE,
                    )
                self.assertEqual("555", venue_id)
                self.assertEqual(C.REDUCE_ONLY, json.loads(requests[0]["data"])["flags"])
            finally:
                await self.ex._web_assistants_factory.close()

    async def test_explicit_ws_submit_rejection_clears_unknown_and_persisted_pending_state(self):
        self.order.exchange_order_id = None
        manager, _ = self._start_funding_recorder()
        await self.ex._persist_tracking_state()
        self.ex._submission_unknown.add("123")
        failures = EventLogger()
        self.ex.add_listener(MarketEvent.OrderFailure, failures)
        row = deriv_order_row()
        row[0] = None
        notification = [1700000001000, "on-req", None, None, row, 10001, "ERROR", "insufficient balance"]
        await self.ex._process_user_event([0, "n", notification])
        await self.ex._process_user_event([0, "n", notification])
        self.assertEqual(OrderState.FAILED, self.order.current_state)
        self.assertNotIn("123", self.ex._submission_unknown)
        self.assertEqual(1, len(failures.event_log))
        with manager.get_new_session() as session:
            self.assertEqual({}, session.query(MarketState).one().saved_state)

    async def test_definitive_rest_rejection_removes_pending_checkpoint_without_duplicate_failure(self):
        self.order.exchange_order_id = None
        manager, _ = self._start_funding_recorder()
        failures = EventLogger()
        self.ex.add_listener(MarketEvent.OrderFailure, failures)
        async with local_http_api([(400, ["error", 10001, "insufficient balance"])]) as requests:
            try:
                with patch.object(
                    BitfinexPerpetualDerivative, "ready", new_callable=unittest.mock.PropertyMock, return_value=True
                ):
                    self.assertIsNone(await self.ex._place_order_and_process_update(self.order))
                self.assertEqual(1, len(requests))
                self.assertEqual(OrderState.FAILED, self.order.current_state)
                self.assertEqual(1, len(failures.event_log))
                with manager.get_new_session() as session:
                    self.assertEqual({}, session.query(MarketState).one().saved_state)
            finally:
                await self.ex._web_assistants_factory.close()

    async def test_ws_submit_rejection_before_rest_timeout_is_not_added_back_to_unknown(self):
        self.order.exchange_order_id = None
        self._start_funding_recorder()

        async def reject_then_timeout(*args, **kwargs):
            row = deriv_order_row()
            row[0] = None
            await self.ex._process_user_event(
                [0, "n", [1700000001000, "on-req", None, None, [row], 10001, "FAILURE", "rejected"]]
            )
            raise BitfinexOrderSubmissionUnknown("ACK lost")

        self.ex._place_order = AsyncMock(side_effect=reject_then_timeout)
        self.assertIsNone(await self.ex._place_order_and_process_update(self.order))
        self.assertEqual(OrderState.FAILED, self.order.current_state)
        self.assertNotIn("123", self.ex._submission_unknown)

    async def test_submit_notifications_do_not_fail_other_or_already_accepted_orders(self):
        self.order.exchange_order_id = None
        row = deriv_order_row(cid=124)
        for notification in (
            [1700000001000, "on-req", None, None, row, 10001, "ERROR", "other CID"],
            [1700000001000, "oc-req", None, None, deriv_order_row(), 10001, "ERROR", "cancel rejection"],
            [1700000001000, "on-req", None, None, deriv_order_row(), None, "SUCCESS", "accepted"],
        ):
            await self.ex._process_user_event([0, "n", notification])
            self.assertEqual(OrderState.PENDING_CREATE, self.order.current_state)
        await self.ex._process_user_event([0, "on", deriv_order_row()])
        await self.ex._process_user_event(
            [
                0,
                "n",
                [
                    1700000001000,
                    "on-req",
                    None,
                    None,
                    deriv_order_row(),
                    10001,
                    "ERROR",
                    "late contradictory notification",
                ],
            ]
        )
        self.assertEqual(OrderState.OPEN, self.order.current_state)

    async def test_completed_fill_waiting_for_order_status_still_emits_completion(self):
        completed = EventLogger()
        self.ex.add_listener(MarketEvent.BuyOrderCompleted, completed)
        self.order.current_state = OrderState.OPEN
        self.ex._order_tracker.process_trade_update(self.ex._trade_update(deriv_trade_row(), self.order))
        self.assertTrue(self.order.is_done)
        self.ex._api_post = AsyncMock(return_value=[deriv_trade_row()])
        await self.ex._process_user_event([0, "oc", deriv_order_row(status="EXECUTED", remaining="0")])
        self.assertEqual(OrderState.FILLED, self.order.current_state)
        self.assertEqual(1, len(completed.event_log))

    async def test_late_rest_state_after_fill_lookup_cannot_replace_ws_completion(self):
        completed, cancelled = EventLogger(), EventLogger()
        self.ex.add_listener(MarketEvent.BuyOrderCompleted, completed)
        self.ex.add_listener(MarketEvent.OrderCancelled, cancelled)
        self.order.current_state = OrderState.OPEN
        fetching, release = asyncio.Event(), asyncio.Event()

        async def delayed_fills(order):
            fetching.set()
            await release.wait()
            return [self.ex._trade_update(deriv_trade_row(), order)]

        self.ex._all_trade_updates_for_order = AsyncMock(side_effect=delayed_fills)
        pending = asyncio.create_task(self.ex._process_order_row(deriv_order_row(status="CANCELED", remaining="0")))
        try:
            await asyncio.wait_for(fetching.wait(), 1)
            self.ex._all_trade_updates_for_order = AsyncMock(
                return_value=[self.ex._trade_update(deriv_trade_row(), self.order)]
            )
            await self.ex._process_user_event([0, "oc", deriv_order_row(status="EXECUTED", remaining="0")])
            release.set()
            await asyncio.wait_for(pending, 1)
            self.assertEqual(OrderState.FILLED, self.order.current_state)
            self.assertEqual(1, len(completed.event_log))
            self.assertEqual(0, len(cancelled.event_log))
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)

    async def test_status_poll_cannot_reopen_order_completed_by_ws_during_request(self):
        self.order.current_state = OrderState.OPEN
        completed = EventLogger()
        self.ex.add_listener(MarketEvent.BuyOrderCompleted, completed)
        polling, release = asyncio.Event(), asyncio.Event()

        async def stale_status(order):
            polling.set()
            await release.wait()
            return OrderUpdate("BTC-USDT", 1700000000.0, OrderState.OPEN, "123", "555", {"bitfinex_executed_base": "0"})

        self.ex._request_order_status = AsyncMock(side_effect=stale_status)
        self.ex._all_trade_updates_for_order = AsyncMock(
            return_value=[self.ex._trade_update(deriv_trade_row(), self.order)]
        )
        pending = asyncio.create_task(self.ex._update_order_status())
        try:
            await asyncio.wait_for(polling.wait(), 1)
            await self.ex._process_user_event([0, "oc", deriv_order_row(status="EXECUTED", remaining="0")])
            release.set()
            self.assertTrue(await asyncio.wait_for(pending, 1))
            self.assertEqual(OrderState.FILLED, self.order.current_state)
            self.assertEqual(1, len(completed.event_log))
            self.assertNotIn("123", self.ex.in_flight_orders)
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)

    async def test_terminal_ws_event_still_reconciles_native_lost_order(self):
        self.order.current_state = OrderState.FAILED
        self.ex._order_tracker = self.ex._create_order_tracker()
        self.ex.restore_tracking_states({"123": self.order.to_json()})
        lost_order = self.ex._order_tracker.lost_orders["123"]
        self.ex._api_post = AsyncMock(return_value=[deriv_trade_row()])
        await self.ex._process_user_event([0, "oc", deriv_order_row(status="EXECUTED", remaining="0")])
        self.assertEqual(Decimal("0.01"), lost_order.executed_amount_base)
        self.assertNotIn("123", self.ex._order_tracker.lost_orders)

    async def test_late_cancel_ack_preserves_ws_terminal_state_and_emits_one_terminal_event(self):
        open_state = self.order.to_json()
        open_state["last_state"] = str(OrderState.OPEN.value)
        for status, remaining, state in (
            ("CANCELED", "0.01", OrderState.CANCELED),
            ("EXECUTED", "0", OrderState.FILLED),
            ("RSN_REJECT", "0.01", OrderState.FAILED),
        ):
            with self.subTest(state=state):
                exchange = BitfinexPerpetualDerivative("key", "secret", trading_pairs=["BTC-USDT"])
                exchange._set_trading_pair_symbol_map(bidict({"tBTCF0:USTF0": "BTC-USDT"}))
                exchange.restore_tracking_states({"123": open_state})
                order = exchange.in_flight_orders["123"]
                _, recorder = self._start_funding_recorder(exchange=exchange)
                cancelled, completed, failed = EventLogger(), EventLogger(), EventLogger()
                exchange.add_listener(MarketEvent.OrderCancelled, cancelled)
                exchange.add_listener(MarketEvent.BuyOrderCompleted, completed)
                exchange.add_listener(MarketEvent.OrderFailure, failed)
                started, release = asyncio.Event(), asyncio.Event()
                row = deriv_order_row(status=status, remaining=remaining)

                async def request(path_url, **kwargs):
                    if path_url == C.CANCEL:
                        started.set()
                        await release.wait()
                        return [
                            1700000001000,
                            "oc-req",
                            None,
                            None,
                            [deriv_order_row(status="CANCELED")],
                            None,
                            "SUCCESS",
                            "",
                        ]
                    return [deriv_trade_row()] if state is OrderState.FILLED else []

                exchange._api_post = AsyncMock(side_effect=request)
                pending = asyncio.create_task(exchange._execute_order_cancel(order))
                try:
                    await asyncio.wait_for(started.wait(), 1)
                    await exchange._process_user_event([0, "oc", row])
                    timestamp = order.last_update_timestamp
                    self.assertEqual(state, order.current_state)
                    release.set()
                    self.assertEqual("123", await asyncio.wait_for(pending, 1))
                    self.assertEqual(state, order.current_state)
                    self.assertEqual(timestamp, order.last_update_timestamp)
                    self.assertTrue(order.is_done)
                    self.assertFalse(order.is_open)
                    self.assertNotIn("123", exchange.in_flight_orders)
                    await exchange._process_user_event([0, "oc", row])
                    self.assertEqual(1, sum(len(logger.event_log) for logger in (cancelled, completed, failed)))
                finally:
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)
                    recorder.stop()

    async def test_cancel_ack_without_ws_confirmation_retains_pending_cancel(self):
        self.order.current_state = OrderState.OPEN
        cancelled = EventLogger()
        self.ex.add_listener(MarketEvent.OrderCancelled, cancelled)
        ack = [1700000001000, "oc-req", None, None, [deriv_order_row(status="CANCELED")], None, "SUCCESS", ""]
        self.ex._api_post = AsyncMock(return_value=ack)
        self.assertEqual("123", await self.ex._execute_order_cancel(self.order))
        self.assertEqual(OrderState.PENDING_CANCEL, self.order.current_state)
        self.assertIn("123", self.ex.in_flight_orders)
        self.assertEqual(0, len(cancelled.event_log))
        self.ex._api_post = AsyncMock(return_value=[])
        await self.ex._process_user_event([0, "oc", deriv_order_row(status="CANCELED")])
        self.assertEqual(OrderState.CANCELED, self.order.current_state)
        self.assertEqual(1, len(cancelled.event_log))

    async def test_ws_terminal_update_queued_at_cancel_ack_cannot_be_overwritten(self):
        self.order.current_state = OrderState.OPEN
        terminal_tasks = []

        async def request(**kwargs):
            terminal_tasks.append(
                self.ex._order_tracker.process_order_update(
                    OrderUpdate("BTC-USDT", 1700000001.0, OrderState.CANCELED, "123", "555")
                )
            )
            return [1700000001000, "oc-req", None, None, [deriv_order_row(status="CANCELED")], None, "SUCCESS", ""]

        self.ex._api_post = AsyncMock(side_effect=request)
        self.assertEqual("123", await self.ex._execute_order_cancel(self.order))
        await asyncio.gather(*terminal_tasks)
        self.assertEqual(OrderState.CANCELED, self.order.current_state)
        self.assertFalse(self.order.is_open)

    async def test_cancel_timeout_retains_live_order_without_fabricating_terminal_state(self):
        self.order.current_state = OrderState.OPEN
        self.ex._api_post = AsyncMock(side_effect=asyncio.TimeoutError)
        self.assertIsNone(await self.ex._execute_order_cancel(self.order))
        self.assertEqual(OrderState.OPEN, self.order.current_state)
        self.assertIn("123", self.ex.in_flight_orders)

    async def test_lost_order_after_timeout_remains_pending(self):
        self.ex._submission_unknown.add(self.order.client_order_id)
        self.order.creation_timestamp = time.time() - 3600
        self.ex._api_post = AsyncMock(return_value=[])

        with self.assertRaises(BitfinexOrderNotFound):
            await self.ex._request_order_status(self.order)
        self.assertIn(self.order.client_order_id, self.ex._submission_unknown)
        self.assertIn(self.order.client_order_id, self.ex.in_flight_orders)

    async def test_lost_order_within_timeout_remains_pending(self):
        self.ex._submission_unknown.add(self.order.client_order_id)
        # Order age within timeout
        self.order.creation_timestamp = time.time() - 5.0
        self.ex._api_post = AsyncMock(return_value=[])

        with self.assertRaises(BitfinexOrderNotFound):
            await self.ex._request_order_status(self.order)
        self.assertIn(self.order.client_order_id, self.ex._submission_unknown)

    async def test_unknown_submit_finds_executed_order_beyond_first_history_page_and_books_fill(self):
        self.order.exchange_order_id = None
        self.ex._submission_unknown.add(self.order.client_order_id)
        page = []
        for i in range(2500):
            row = deriv_order_row(cid=1000 + i)
            row[0], row[4] = 10000 + i, 1700000010000 + (2500 - i)
            page.append(row)
        executed = deriv_order_row(status="EXECUTED", remaining="0")
        self.ex._api_post = AsyncMock(side_effect=[[], page, [page[-1], executed], [deriv_trade_row()]])

        self.assertTrue(await self.ex._update_order_status())
        self.assertEqual("555", self.order.exchange_order_id)
        self.assertEqual(Decimal("0.01"), self.order.executed_amount_base)
        self.assertEqual(OrderState.FILLED, self.order.current_state)
        self.assertNotIn(self.order.client_order_id, self.ex._submission_unknown)
        first_query, second_query = [call.kwargs["data"] for call in self.ex._api_post.await_args_list[1:3]]
        self.assertEqual(2500, first_query["limit"])
        self.assertEqual(first_query["start"], second_query["start"])
        self.assertEqual(page[-1][4], second_query["end"])

    async def test_history_with_saturated_timestamp_boundary_retains_tracking(self):
        self.order.exchange_order_id = None
        self.ex._submission_unknown.add(self.order.client_order_id)
        page = [deriv_order_row(cid=1000 + i) for i in range(2500)]
        self.ex._api_post = AsyncMock(side_effect=[[], page, page])

        self.assertFalse(await self.ex._update_order_status())
        self.assertEqual(3, self.ex._api_post.await_count)
        self.assertIsNone(self.order.exchange_order_id)
        self.assertEqual(OrderState.PENDING_CREATE, self.order.current_state)
        self.assertIn(self.order.client_order_id, self.ex._submission_unknown)
        self.assertIn(self.order.client_order_id, self.ex.in_flight_orders)

    async def test_history_pagination_transport_failure_retains_tracking(self):
        self.order.exchange_order_id = None
        self.ex._submission_unknown.add(self.order.client_order_id)
        page = [deriv_order_row(cid=1000 + i) for i in range(2500)]
        self.ex._api_post = AsyncMock(side_effect=[[], page, IOError("history unavailable")])

        self.assertFalse(await self.ex._update_order_status())
        self.assertIn(self.order.client_order_id, self.ex._submission_unknown)
        self.assertIn(self.order.client_order_id, self.ex.in_flight_orders)
        self.assertEqual(OrderState.PENDING_CREATE, self.order.current_state)

    async def test_history_exhaustion_does_not_prove_unknown_submit_was_rejected(self):
        self.order.exchange_order_id = None
        self.ex._submission_unknown.add(self.order.client_order_id)
        page = [deriv_order_row(cid=1000 + i) for i in range(2500)]
        self.ex._api_post = AsyncMock(side_effect=[[], page, []])

        self.assertFalse(await self.ex._update_order_status())
        self.assertEqual(3, self.ex._api_post.await_count)
        self.assertIn(self.order.client_order_id, self.ex._submission_unknown)
        self.assertEqual(OrderState.PENDING_CREATE, self.order.current_state)

    def test_unknown_order_state_mapped_to_failed(self):
        forced_row = deriv_order_row(status="FORCED")
        state = self.ex._state_from_row(forced_row)
        self.assertEqual(OrderState.FAILED, state)

    async def test_perpetual_trade_update_fee_structure(self):
        trade_data = deriv_trade_row(fee="-0.15")
        update = self.ex._trade_update(trade_data, self.order)
        self.assertIsNotNone(update)
        self.assertEqual("77", update.trade_id)
        self.assertEqual(Decimal("0.01"), update.fill_base_amount)
        self.assertEqual(Decimal("60000"), update.fill_price)
        # OPEN action -> AddedToCostTradeFee
        self.assertIsInstance(update.fee, AddedToCostTradeFee)
        self.assertEqual(Decimal("0.15"), update.fee.flat_fees[0].amount)
        self.assertEqual("USDT", update.fee.flat_fees[0].token)

    async def test_perpetual_trade_update_close_fee_structure(self):
        self.order.position = PositionAction.CLOSE
        trade_data = deriv_trade_row(fee="-0.10")
        update = self.ex._trade_update(trade_data, self.order)
        self.assertIsInstance(update.fee, DeductedFromReturnsTradeFee)
        self.assertEqual(Decimal("0.10"), update.fee.flat_fees[0].amount)

    async def test_margin_wallet_balances_isolated_from_spot(self):
        # Case 1: UST (spot margin) appears BEFORE USTF0 (derivatives margin)
        wallets_order_1 = [
            ["exchange", "UST", "1000.0", 0, "1000.0"],  # Spot wallet - must be ignored!
            ["margin", "UST", "9000.0", 0, "9000.0"],  # Spot margin wallet - must be ignored!
            ["margin", "USTF0", "100.0", 0, "100.0"],  # Derivatives collateral - must be taken!
            ["margin", "BTCF0", "1.5", 0, "1.0"],
        ]
        self.ex._apply_wallets(wallets_order_1, snapshot=True)
        self.assertEqual(Decimal("100.0"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("100.0"), self.ex.get_available_balance("USDT"))
        self.assertEqual(Decimal("1.5"), self.ex.get_balance("BTC"))
        self.assertTrue(self.ex._balances_initialized)

        # Case 2: UST (spot margin) appears AFTER USTF0 (derivatives margin)
        wallets_order_2 = [
            ["margin", "USTF0", "100.0", 0, "100.0"],  # Derivatives collateral
            ["margin", "UST", "9000.0", 0, "9000.0"],  # Spot margin wallet - must not overwrite!
        ]
        self.ex._apply_wallets(wallets_order_2, snapshot=True)
        self.assertEqual(Decimal("100.0"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("100.0"), self.ex.get_available_balance("USDT"))

    async def test_apply_wallets_preserves_cached_available_when_null(self):
        # Initial balance with available known
        self.ex._apply_wallets([["margin", "USTF0", "100.0", 0, "80.0"]], snapshot=True)
        self.assertEqual(Decimal("100.0"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("80.0"), self.ex.get_available_balance("USDT"))

        # Subsequent balance update with row[4] = None sets available budget to 0 and records last-known
        self.ex._apply_wallets([["margin", "USTF0", "20.0", 0, None]])
        self.assertEqual(Decimal("20.0"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.assertEqual(Decimal("80.0"), self.ex._last_known_available.get("USDT"))
        self.assertIn("USDT", self.ex._unknown_available)

    async def test_update_balances_requests_calc_when_available_is_null(self):
        self.ex._api_post = AsyncMock(return_value=[["margin", "USTF0", "100.0", 0, None]])
        mock_ds = MagicMock()
        mock_ds.authenticated = True
        mock_ds.epoch = 0
        self.ex._user_stream_tracker._data_source = mock_ds
        await self.ex._update_balances()
        mock_ds.request_wallet_calculation.assert_called_once_with("USTF0")

    async def test_rest_wallet_snapshot_cannot_increase_collateral_after_newer_ws_update(self):
        self.ex._apply_wallets([["margin", "USTF0", "100", 0, "100"]], snapshot=True)
        started, response = asyncio.Event(), asyncio.get_running_loop().create_future()

        async def request(**kwargs):
            started.set()
            return await response

        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_balances())
        await asyncio.wait_for(started.wait(), 1)
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, "20"]])
        response.set_result([["margin", "USTF0", "100", 0, "100"]])
        self.assertFalse(await asyncio.wait_for(pending, 1))
        self.assertEqual(Decimal("20"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("20"), self.ex.get_available_balance("USDT"))

    async def test_rest_wallet_snapshot_cannot_delete_wallets_from_newer_ws_snapshot(self):
        started, response = asyncio.Event(), asyncio.get_running_loop().create_future()

        async def request(**kwargs):
            started.set()
            return await response

        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_balances())
        await asyncio.wait_for(started.wait(), 1)
        await self.ex._process_user_event(
            [0, "ws", [["margin", "USTF0", "20", 0, "20"], ["margin", "BTCF0", "1", 0, "0.5"]]]
        )
        response.set_result([])
        self.assertFalse(await asyncio.wait_for(pending, 1))
        self.assertEqual(Decimal("20"), self.ex.get_available_balance("USDT"))
        self.assertEqual(Decimal("1"), self.ex.get_balance("BTC"))
        self.assertEqual(Decimal("0.5"), self.ex.get_available_balance("BTC"))

    async def test_old_wallet_request_cannot_overwrite_newer_rest_result_or_connection(self):
        started, response = asyncio.Event(), asyncio.get_running_loop().create_future()

        async def request(**kwargs):
            started.set()
            return await response

        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_balances())
        await asyncio.wait_for(started.wait(), 1)
        self.ex._api_post = AsyncMock(return_value=[["margin", "USTF0", "30", 0, "20"]])
        self.assertTrue(await self.ex._update_balances())
        response.set_result([["margin", "USTF0", "100", 0, "100"]])
        self.assertFalse(await asyncio.wait_for(pending, 1))
        self.assertEqual(Decimal("20"), self.ex.get_available_balance("USDT"))

        response = asyncio.get_running_loop().create_future()
        started.clear()
        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_balances())
        await asyncio.wait_for(started.wait(), 1)
        self.ex._user_stream_tracker.data_source.epoch += 1
        response.set_result([])
        self.assertFalse(await asyncio.wait_for(pending, 1))
        self.assertEqual(Decimal("30"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("20"), self.ex.get_available_balance("USDT"))

    async def test_positions_update_and_snapshot_removal(self):
        # Initial positions: short position with negative amount
        rows = [
            deriv_position_row("tBTCF0:USTF0", status="ACTIVE", amount="-0.5", base_price="60000", pl="150", lev="10")
        ]
        self.ex._api_post = AsyncMock(return_value=rows)
        await self.ex._update_positions()
        pos = self.ex.account_positions.get("BTC-USDT")
        self.assertIsNotNone(pos)
        self.assertEqual(PositionSide.SHORT, pos.position_side)
        self.assertEqual(Decimal("-0.5"), pos.amount)
        self.assertEqual(Decimal("60000"), pos.entry_price)
        self.assertEqual(Decimal("150"), pos.unrealized_pnl)
        self.assertEqual(Decimal("10"), pos.leverage)

        # Snapshot without position removes it
        self.ex._api_post = AsyncMock(return_value=[])
        await self.ex._update_positions()
        self.assertNotIn("BTC-USDT", self.ex.account_positions)

    async def test_user_stream_position_events(self):
        # ps: position snapshot with short position (negative amount preserved)
        ps_event = [0, "ps", [deriv_position_row("tBTCF0:USTF0", amount="-0.2", base_price="61000")]]
        await self.ex._process_user_event(ps_event)
        pos = self.ex.account_positions.get("BTC-USDT")
        self.assertIsNotNone(pos)
        self.assertEqual(PositionSide.SHORT, pos.position_side)
        self.assertEqual(Decimal("-0.2"), pos.amount)

        # pu: position update
        pu_event = [0, "pu", deriv_position_row("tBTCF0:USTF0", amount="0.8", base_price="60500")]
        await self.ex._process_user_event(pu_event)
        pos = self.ex.account_positions.get("BTC-USDT")
        self.assertEqual(PositionSide.LONG, pos.position_side)
        self.assertEqual(Decimal("0.8"), pos.amount)

        # pc: position close
        pc_event = [0, "pc", deriv_position_row("tBTCF0:USTF0", amount="0")]
        await self.ex._process_user_event(pc_event)
        self.assertNotIn("BTC-USDT", self.ex.account_positions)

    async def test_rest_position_snapshot_cannot_delete_new_ws_position(self):
        started, response = asyncio.Event(), asyncio.get_running_loop().create_future()

        async def request(**kwargs):
            started.set()
            return await response

        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_positions())
        await started.wait()
        await self.ex._process_user_event([0, "pn", deriv_position_row(amount="0.5")])
        response.set_result([])
        self.assertFalse(await pending)
        self.assertEqual(Decimal("0.5"), self.ex.account_positions["BTC-USDT"].amount)

    async def test_rest_position_snapshot_cannot_reopen_ws_closed_position(self):
        await self.ex._process_user_event([0, "ps", [deriv_position_row()]])
        started, response = asyncio.Event(), asyncio.get_running_loop().create_future()

        async def request(**kwargs):
            started.set()
            return await response

        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_positions())
        await started.wait()
        await self.ex._process_user_event([0, "pc", deriv_position_row(status="CLOSED", amount="0")])
        response.set_result([deriv_position_row()])
        self.assertFalse(await pending)
        self.assertNotIn("BTC-USDT", self.ex.account_positions)

    async def test_rest_position_snapshot_cannot_overwrite_newer_ws_snapshot(self):
        started, response = asyncio.Event(), asyncio.get_running_loop().create_future()

        async def request(**kwargs):
            started.set()
            return await response

        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_positions())
        await started.wait()
        await self.ex._process_user_event([0, "ps", [deriv_position_row(amount="-0.8", base_price="61000")]])
        response.set_result([deriv_position_row(amount="0.1")])
        self.assertFalse(await pending)
        position = self.ex.account_positions["BTC-USDT"]
        self.assertEqual(Decimal("-0.8"), position.amount)
        self.assertEqual(Decimal("61000"), position.entry_price)

    async def test_old_position_request_cannot_overwrite_newer_rest_result_or_connection(self):
        started, response = asyncio.Event(), asyncio.get_running_loop().create_future()

        async def request(**kwargs):
            started.set()
            return await response

        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_positions())
        await started.wait()
        self.ex._api_post = AsyncMock(return_value=[deriv_position_row(amount="-0.9")])
        self.assertTrue(await self.ex._update_positions())
        response.set_result([deriv_position_row(amount="0.1")])
        self.assertFalse(await pending)
        self.assertEqual(Decimal("-0.9"), self.ex.account_positions["BTC-USDT"].amount)
        response = asyncio.get_running_loop().create_future()
        started.clear()
        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_positions())
        await started.wait()
        self.ex._user_stream_tracker.data_source.epoch += 1
        response.set_result([])
        self.assertFalse(await pending)
        self.assertEqual(Decimal("-0.9"), self.ex.account_positions["BTC-USDT"].amount)

    async def test_initial_order_book_tracker_recovers_after_snapshot_timeout(self):
        tracker, ds = self.ex.order_book_tracker, self.ex._orderbook_ds
        tracker._sleep = AsyncMock()
        pending = asyncio.create_task(tracker._init_order_books())
        try:
            with patch.object(C, "STREAM_TIMEOUT", 0.01):
                await asyncio.sleep(0.04)
                self.assertFalse(pending.done())
                sequence, channels, books = SequenceTracker(), {}, {}
                ds._process_message(
                    {"event": "subscribed", "channel": "book", "chanId": 1, "symbol": "tBTCF0:USTF0"},
                    sequence,
                    channels,
                    books,
                    ["BTC-USDT"],
                )
                ds._process_message([1, [[60000, 1, 1], [60001, 1, -1]], 1], sequence, channels, books, ["BTC-USDT"])
                ds._process_message([1, "cs", books["BTC-USDT"].checksum(), 2], sequence, channels, books, ["BTC-USDT"])
                await asyncio.wait_for(pending, 1)
                self.assertTrue(tracker.ready)
                self.assertEqual(60000, tracker.order_books["BTC-USDT"].get_price(False))
        finally:
            tasks = list(tracker._tracking_tasks.values())
            tracker.stop()
            pending.cancel()
            await asyncio.gather(pending, *tasks, return_exceptions=True)

    async def test_initial_snapshot_wait_can_be_cancelled(self):
        pending = asyncio.create_task(self.ex._orderbook_ds._order_book_snapshot("BTC-USDT"))
        with patch.object(C, "STREAM_TIMEOUT", 0.01):
            await asyncio.sleep(0.025)
            pending.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await pending

    async def test_funding_initialization_retries_invalid_rest_values(self):
        valid = FundingInfo("BTC-USDT", Decimal("NaN"), Decimal("60000"), int(time.time()) + 3600, Decimal("0"))
        self.ex._orderbook_ds.get_funding_info = AsyncMock(side_effect=[IOError("invalid status"), valid])
        self.ex._sleep = AsyncMock()
        await self.ex._init_funding_info()
        self.assertEqual(2, self.ex._orderbook_ds.get_funding_info.await_count)
        self.ex._sleep.assert_awaited_once_with(5)
        self.assertIs(valid, self.ex.get_funding_info("BTC-USDT"))

    async def test_funding_readiness_requires_valid_ws_values_and_valid_applied_state(self):
        pair, ds = "BTC-USDT", self.ex._orderbook_ds
        sequence, channels, books = SequenceTracker(), {}, {}
        ds._process_message(
            {"event": "subscribed", "channel": "book", "chanId": 1, "symbol": "tBTCF0:USTF0"},
            sequence,
            channels,
            books,
            [pair],
        )
        ds._process_message([1, [[60000, 1, 1], [60001, 1, -1]], 1], sequence, channels, books, [pair])
        ds._process_message([1, "cs", books[pair].checksum(), 2], sequence, channels, books, [pair])
        self.ex.order_books[pair] = await ds.get_new_order_book(pair)
        channels[2] = ("status", pair)
        body = [None] * 15
        body[0], body[7], body[11], body[14] = int(time.time() * 1000), (int(time.time()) + 3600) * 1000, "0", "60000"
        info = FundingInfo(pair, Decimal("NaN"), Decimal("60000"), body[7] // 1000, Decimal("0"))
        self.ex._perpetual_trading.initialize_funding_info(info)
        counter = 2
        for index, value in (
            (14, None),
            (14, "NaN"),
            (14, "Infinity"),
            (14, 0),
            (14, -1),
            (11, None),
            (11, "NaN"),
            (11, "-Infinity"),
            (7, None),
            (7, 0),
            (7, int(time.time() - 1) * 1000),
        ):
            with self.subTest(index=index, value=value):
                counter += 1
                ds._process_message([2, body, counter], sequence, channels, books, [pair])
                update = ds._message_queue[ds._funding_info_messages_queue_key].get_nowait()
                info.update(update)
                self.assertTrue(ds.is_ready())
                invalid = list(body)
                invalid[index] = value
                counter += 1
                ds._process_message([2, invalid, counter], sequence, channels, books, [pair])
                self.assertFalse(ds.is_ready())
                self.assertNotIn(pair, ds._last_funding_info_received)
                self.assertTrue(ds._message_queue[ds._funding_info_messages_queue_key].empty())
        counter += 1
        ds._process_message([2, body, counter], sequence, channels, books, [pair])
        info.update(ds._message_queue[ds._funding_info_messages_queue_key].get_nowait())
        self.assertTrue(ds.is_ready())
        info.rate = Decimal("NaN")
        self.assertFalse(ds.is_ready())

    async def test_fetch_last_fee_payment_with_historical_rate(self):
        # Ledger entry category 29: [ID, CURRENCY, WALLET, MTS, null, AMOUNT, BALANCE, null, DESCRIPTION]
        ledger_rows = [
            [
                999,
                "USTF0",
                "margin",
                1792886400000,
                None,
                "-2.5",
                "4997.5",
                None,
                "Derivatives funding payment on tBTCF0:USTF0",
            ]
        ]
        self.ex._api_post = AsyncMock(return_value=ledger_rows)
        # Mock status hist endpoint returning historical funding rate at index 11
        hist_row = [
            1792886400000,
            None,
            80500,
            80450,
            None,
            60000000,
            None,
            1792915200000,
            0.0003,
            100,
            None,
            0.00015,
            None,
            None,
            80520,
        ]
        self.ex._api_get = AsyncMock(return_value=[hist_row])

        ts, rate, amount = await self.ex._fetch_last_fee_payment("BTC-USDT")
        self.assertEqual(1792886400.0, ts)
        self.assertEqual(Decimal("-2.5"), amount)
        # FIX-02: equal MTS and a finite CURRENT_FUNDING do not identify the ledger payment.
        self.assertIsNone(rate)
        params = self.ex._api_get.await_args.kwargs["params"]
        self.assertEqual(-1, params["sort"])
        self.assertEqual(1792886400000, params["end"])

    async def test_funding_payment_ignores_other_pairs_with_single_configured_pair(self):
        # Bot has only BTC-USDT configured, but ledger contains an ETH funding payment
        self.assertEqual(["BTC-USDT"], self.ex._trading_pairs)
        ledger_rows = [
            [
                888,
                "USTF0",
                "margin",
                1792886400000,
                None,
                "-1.2",
                "4998.8",
                None,
                "Derivatives funding payment on tETHF0:USTF0",
            ]
        ]
        self.ex._api_post = AsyncMock(return_value=ledger_rows)
        ts, rate, amount = await self.ex._fetch_last_fee_payment("BTC-USDT")
        # Must NOT attribute ETH payment to BTC-USDT!
        self.assertEqual(0.0, ts)
        self.assertEqual(Decimal("0"), rate)
        self.assertEqual(Decimal("0"), amount)

    async def test_unknown_historical_rate_preserves_actual_payment_and_emits_none(self):
        self._start_funding_recorder()
        events = EventLogger()
        self.ex.add_listener(MarketEvent.FundingPaymentCompleted, events)
        for ledger_id, response in enumerate(
            (IOError("status unavailable"), [], [[None] * 12], [[None] * 11 + ["NaN"]], [[None] * 11 + ["Infinity"]]),
            start=3000,
        ):
            with self.subTest(response=response):
                self.ex._api_post = AsyncMock(
                    return_value=[
                        [
                            ledger_id,
                            "USTF0",
                            "margin",
                            1792886400000,
                            None,
                            "-2.5",
                            "100",
                            None,
                            "Derivatives funding payment on tBTCF0:USTF0",
                        ]
                    ]
                )
                self.ex._api_get = (
                    AsyncMock(side_effect=response)
                    if isinstance(response, Exception)
                    else AsyncMock(return_value=response)
                )
                self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
                self.assertIsNone(events.event_log[-1].funding_rate)
                self.assertEqual(Decimal("-2.5"), events.event_log[-1].amount)
                self.assertIn(ledger_id, self.ex._processed_funding_ledger_ids)
        self.assertEqual(5, len(events.event_log))

    async def test_failed_funding_event_is_retried_before_ledger_is_marked_processed(self):
        self._start_funding_recorder()
        self.ex._fetch_funding_payments = AsyncMock(return_value=[(3001, 1792886400.0, 1792886400000, Decimal("-2.5"))])
        self.ex._fetch_historical_funding_rate = AsyncMock(return_value=None)
        with patch.object(self.ex, "trigger_event", side_effect=RuntimeError("event unavailable")):
            self.assertFalse(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        self.assertNotIn(3001, self.ex._processed_funding_ledger_ids)
        self.assertNotIn("BTC-USDT", self.ex._last_funding_fee_payment_ts)
        events = EventLogger()
        self.ex.add_listener(MarketEvent.FundingPaymentCompleted, events)
        self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        self.assertEqual(1, len(events.event_log))
        self.assertIn(3001, self.ex._processed_funding_ledger_ids)

    async def test_fetch_last_fee_payment_propagates_api_error(self):
        self.ex._api_post = AsyncMock(side_effect=IOError("Bitfinex rate limit 429"))
        with self.assertRaises(IOError):
            await self.ex._fetch_last_fee_payment("BTC-USDT")

        # And _update_funding_payment properly reports failure (False) rather than masking it
        success = await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True)
        self.assertFalse(success)

    async def test_update_funding_payment_processes_multiple_missed_payments_and_deduplicates(self):
        self._start_funding_recorder()
        event_logger = EventLogger()
        self.ex.add_listener(MarketEvent.FundingPaymentCompleted, event_logger)

        # Two payments during outage
        ledger_rows = [
            [
                1002,
                "USTF0",
                "margin",
                1792828800000,
                None,
                "-3.0",
                "4994.5",
                None,
                "Derivatives funding payment on tBTCF0:USTF0",
            ],
            [
                1001,
                "USTF0",
                "margin",
                1792800000000,
                None,
                "-2.5",
                "4997.5",
                None,
                "Derivatives funding payment on tBTCF0:USTF0",
            ],
        ]
        self.ex._api_post = AsyncMock(return_value=ledger_rows)
        self.ex._api_get = AsyncMock(return_value=[])

        self.ex._last_funding_fee_payment_ts["BTC-USDT"] = 1792700000.0
        success = await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True)
        self.assertTrue(success)

        # Both events must be triggered in chronological order
        self.assertEqual(2, len(event_logger.event_log))
        self.assertEqual(1792800000.0, event_logger.event_log[0].timestamp)
        self.assertEqual(Decimal("-2.5"), event_logger.event_log[0].amount)
        self.assertEqual(1792828800.0, event_logger.event_log[1].timestamp)
        self.assertEqual(Decimal("-3.0"), event_logger.event_log[1].amount)

        # Second poll with same entries must be deduplicated
        event_logger.clear()
        success = await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True)
        self.assertTrue(success)
        self.assertEqual(0, len(event_logger.event_log))

    async def test_funding_payments_with_identical_timestamps_emitted(self):
        self._start_funding_recorder()
        event_logger = EventLogger()
        self.ex.add_listener(MarketEvent.FundingPaymentCompleted, event_logger)

        # Two payments with identical timestamps but different ledger IDs (e.g. 2001 and 2002)
        ledger_rows = [
            [
                2002,
                "USTF0",
                "margin",
                1792800000000,
                None,
                "-1.5",
                "4995.0",
                None,
                "Derivatives funding payment on tBTCF0:USTF0",
            ],
            [
                2001,
                "USTF0",
                "margin",
                1792800000000,
                None,
                "-1.0",
                "4996.5",
                None,
                "Derivatives funding payment on tBTCF0:USTF0",
            ],
        ]
        self.ex._api_post = AsyncMock(return_value=ledger_rows)
        self.ex._api_get = AsyncMock(return_value=[])

        self.ex._last_funding_fee_payment_ts["BTC-USDT"] = 1792700000.0
        success = await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True)
        self.assertTrue(success)
        self.assertEqual(2, len(event_logger.event_log))
        self.assertEqual(Decimal("-1.0"), event_logger.event_log[0].amount)
        self.assertEqual(Decimal("-1.5"), event_logger.event_log[1].amount)

    async def test_funding_payment_rejects_wbtc_for_btc(self):
        ledger_rows = [
            [
                2003,
                "USTF0",
                "margin",
                1792886400000,
                None,
                "-2.0",
                "4990.0",
                None,
                "Derivatives funding payment on tWBTCF0:USTF0",
            ],
        ]
        self.ex._api_post = AsyncMock(return_value=ledger_rows)
        ts, rate, amount = await self.ex._fetch_last_fee_payment("BTC-USDT")
        self.assertEqual(0.0, ts)
        self.assertEqual(Decimal("0"), amount)

    def test_funding_description_matches_whole_unambiguous_pair_tokens(self):
        self.ex._set_trading_pair_symbol_map(
            bidict(
                {
                    "tBTCF0:USTF0": "BTC-USDT",
                    "tETHF0:USTF0": "ETH-USDT",
                    "tTRXF0:USTF0": "TRX-USDT",
                    "tTBTCF0:USTF0": "TBTC-USDT",
                }
            )
        )
        cases = {
            "funding on BTC-USDT": "BTC-USDT",
            "funding on (btc-usdt), paid": "BTC-USDT",
            "funding on tBTCF0:USTF0": "BTC-USDT",
            "funding on BTCF0:USTF0 and BTC-USDT": "BTC-USDT",
            "funding on WBTC-USDT": "WBTC-USDT",
            "funding on BTC-USDTX": None,
            "funding on BTC-USDT-SWAP": None,
            "funding on tWBTCF0:USTF0": None,
            "funding on BTC-USDT and WBTC-USDT": None,
            "funding on tBTCF0:USTF0 and tETHF0:USTF0": None,
            "funding on tTRXF0:USTF0": "TRX-USDT",
            "funding on TRXF0:USTF0": "TRX-USDT",
            "funding on TBTCF0:USTF0": "TBTC-USDT",
            "unknown funding event": None,
        }
        for description, expected in cases.items():
            with self.subTest(description=description):
                self.assertEqual(expected, self.ex._funding_pair_from_description(description))

    async def test_funding_fetch_does_not_assign_wbtc_or_ambiguous_descriptions_to_btc(self):
        rows = [
            deriv_funding_ledger_row(7001, 1792886400000, "funding on WBTC-USDT"),
            deriv_funding_ledger_row(7002, 1792886400001, "funding on BTC-USDT and WBTC-USDT"),
        ]
        self.ex._api_post = AsyncMock(return_value=rows)
        self.assertEqual([], await self.ex._fetch_funding_payments("BTC-USDT"))
        self.assertEqual({7002: 1792886400001}, self.ex._unresolved_funding_ledgers["BTC-USDT"])
        self.assertFalse(self.ex._processed_funding_ledger_ids)

    async def test_unresolved_funding_is_replayed_after_restart_and_recorder_failure(self):
        old_mts, new_mts = 1792886400000, 1792886500000
        rows = [
            deriv_funding_ledger_row(7202, new_mts, "funding on tBTCF0:USTF0", "-4"),
            deriv_funding_ledger_row(7201, old_mts, "unrecognized funding event", "-3"),
        ]
        starts = []

        async def ledgers(path_url, data, **kwargs):
            starts.append(data.get("start"))
            return [row for row in rows if data.get("start", 0) <= row[3] <= data["end"]]

        config = ClientConfigAdapter(ClientConfigMap())
        with TemporaryDirectory() as task_temp:
            db_path = str(Path(task_temp) / "funding-rescan.sqlite")
            manager = SQLConnectionManager(config, SQLConnectionType.TRADE_FILLS, db_path=db_path)
            _, recorder = self._start_funding_recorder(manager=manager)
            self.ex._api_post = AsyncMock(side_effect=ledgers)
            self.ex._api_get = AsyncMock(return_value=[])
            try:
                self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
                self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
                self.assertEqual([None, old_mts], starts)
                self.assertEqual({7201: old_mts}, self.ex._unresolved_funding_ledgers["BTC-USDT"])
                self.assertEqual({7202}, self.ex._processed_funding_ledger_ids)
                with manager.get_new_session() as session:
                    self.assertEqual(["7202"], [payment.payment_id for payment in session.query(FundingPayment).all()])
            finally:
                recorder.stop()
                manager.engine.dispose()

            reopened = SQLConnectionManager(config, SQLConnectionType.TRADE_FILLS, db_path=db_path)
            restarted = BitfinexPerpetualDerivative("key", "secret", trading_pairs=["BTC-USDT"])
            restarted._set_trading_pair_symbol_map(bidict({"tBTCF0:USTF0": "BTC-USDT"}))
            _, restored_recorder = self._start_funding_recorder(exchange=restarted, manager=reopened)
            restarted._api_post = AsyncMock(side_effect=ledgers)
            restarted._api_get = AsyncMock(return_value=[])
            try:
                self.assertEqual(new_mts / 1000, restarted._last_funding_fee_payment_ts["BTC-USDT"])
                self.assertTrue(await restarted._update_funding_payment("BTC-USDT", fire_event_on_new=True))
                self.assertIsNone(starts[-1])  # A restored newer cursor must not skip the old unknown ledger.
                self.assertEqual({7201: old_mts}, restarted._unresolved_funding_ledgers["BTC-USDT"])

                # Simulate an explicitly resolved description. It is a synthetic fixture,
                # not a claim that Bitfinex rewrites descriptions on real ledgers.
                rows[1][8] = "funding on BTC-USDT"

                def fail_commit(connection):
                    raise OperationalError("COMMIT", {}, RuntimeError("disk unavailable"))

                event.listen(reopened.engine, "commit", fail_commit)
                try:
                    self.assertFalse(await restarted._update_funding_payment("BTC-USDT", fire_event_on_new=True))
                finally:
                    event.remove(reopened.engine, "commit", fail_commit)
                self.assertEqual(old_mts, starts[-1])
                self.assertNotIn(7201, restarted._processed_funding_ledger_ids)
                self.assertEqual({7201: old_mts}, restarted._unresolved_funding_ledgers["BTC-USDT"])

                self.assertTrue(await restarted._update_funding_payment("BTC-USDT", fire_event_on_new=True))
                self.assertEqual(old_mts, starts[-1])
                self.assertEqual({}, restarted._unresolved_funding_ledgers["BTC-USDT"])
                self.assertTrue(await restarted._update_funding_payment("BTC-USDT", fire_event_on_new=True))
                self.assertEqual(new_mts, starts[-1])
                with reopened.get_new_session() as session:
                    payments = session.query(FundingPayment).order_by(FundingPayment.timestamp).all()
                    self.assertEqual(["7201", "7202"], [payment.payment_id for payment in payments])
                    self.assertEqual([-3.0, -4.0], [payment.amount for payment in payments])
                    self.assertEqual([None, None], [payment.rate for payment in payments])
            finally:
                restored_recorder.stop()
                reopened.engine.dispose()

    async def test_unresolved_funding_id_survives_transient_omission_from_history(self):
        old_mts, new_mts = 1792886400000, 1792886500000
        unknown = deriv_funding_ledger_row(7301, old_mts, "unrecognized funding event")
        known = deriv_funding_ledger_row(7302, new_mts, "funding on BTC-USDT")
        self.ex._processed_funding_ledger_ids.add(7302)
        self.ex._api_post = AsyncMock(side_effect=[[known, unknown], [known], [known, unknown]])
        for _ in range(3):
            await self.ex._fetch_funding_payments("BTC-USDT", start_time=new_mts)
            self.assertEqual({7301: old_mts}, self.ex._unresolved_funding_ledgers["BTC-USDT"])
        starts = [call.kwargs["data"].get("start") for call in self.ex._api_post.await_args_list]
        self.assertEqual([None, old_mts, old_mts], starts)

        # A changed description on an already committed ID must not pin the window.
        known[8] = "unrecognized description on an already recorded ledger"
        self.ex._api_post = AsyncMock(return_value=[known, unknown])
        await self.ex._fetch_funding_payments("BTC-USDT", start_time=new_mts)
        self.assertEqual({7301: old_mts}, self.ex._unresolved_funding_ledgers["BTC-USDT"])

    async def test_failed_funding_history_page_does_not_complete_initial_scan(self):
        page = [
            deriv_funding_ledger_row(7402, 1792886500000, "unrecognized funding event"),
            deriv_funding_ledger_row(7401, 1792886400000, "unrecognized funding event"),
        ]
        self.ex._api_post = AsyncMock(side_effect=[page, IOError("history page failed")])
        with self.assertRaisesRegex(IOError, "history page failed"):
            await self.ex._fetch_funding_payments("BTC-USDT", start_time=1792886500000, limit=2)
        self.assertNotIn("BTC-USDT", self.ex._funding_history_scanned)
        self.assertEqual({}, self.ex._unresolved_funding_ledgers)
        self.ex._api_post = AsyncMock(return_value=[])
        await self.ex._fetch_funding_payments("BTC-USDT", start_time=1792886500000, limit=2)
        self.assertNotIn("start", self.ex._api_post.await_args.kwargs["data"])

    async def test_native_funding_events_preserve_same_timestamp_ids_and_pairs(self):
        self.ex._trading_pairs.append("ETH-USDT")
        self.ex._set_trading_pair_symbol_map(bidict({"tBTCF0:USTF0": "BTC-USDT", "tETHF0:USTF0": "ETH-USDT"}))
        manager, _ = self._start_funding_recorder()
        mts = 1792886400000

        async def payments(trading_pair, **kwargs):
            ids = [4001, 4002] if trading_pair == "BTC-USDT" else [4003]
            return [(ledger_id, mts / 1000, mts, Decimal("-2.5")) for ledger_id in ids]

        self.ex._fetch_funding_payments = AsyncMock(side_effect=payments)
        self.ex._fetch_historical_funding_rate = AsyncMock(return_value=None)
        for _ in range(2):
            # Lose the in-memory cache: durable identity must still prevent duplicates.
            self.ex._processed_funding_ledger_ids.clear()
            with self.assertNoLogs("hummingbot.core.event.event_reporter", level="ERROR"):
                self.assertEqual(
                    [True, True],
                    await asyncio.gather(
                        self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True),
                        self.ex._update_funding_payment("ETH-USDT", fire_event_on_new=True),
                    ),
                )
        with manager.get_new_session() as session:
            rows = session.query(FundingPayment).all()
            self.assertEqual(
                {("BTC-USDT", "4001"), ("BTC-USDT", "4002"), ("ETH-USDT", "4003")},
                {(row.symbol, row.payment_id) for row in rows},
            )
            self.assertEqual([-2.5] * 3, [row.amount for row in rows])
            self.assertTrue(all(row.rate is None for row in rows))

    async def test_native_recorder_commit_failure_is_retried_after_pubsub_catches_error(self):
        manager, _ = self._start_funding_recorder()
        self.ex._fetch_funding_payments = AsyncMock(
            return_value=[
                (4101, 1792886400.0, 1792886400000, Decimal("-2.5")),
                (4102, 1792915200.0, 1792915200000, Decimal("1.5")),
            ]
        )
        self.ex._fetch_historical_funding_rate = AsyncMock(return_value=Decimal("0"))
        events = EventLogger()
        self.ex.add_listener(MarketEvent.FundingPaymentCompleted, events)

        def fail_commit(connection):
            raise OperationalError("COMMIT", {}, RuntimeError("injected disk failure"))

        event.listen(manager.engine, "commit", fail_commit)
        try:
            self.assertFalse(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        finally:
            event.remove(manager.engine, "commit", fail_commit)
        self.assertEqual(1, len(events.event_log))  # Native PubSub delivered and swallowed recorder's error.
        self.assertFalse(events.event_log[0].recording_future.result())
        self.assertFalse(self.ex._processed_funding_ledger_ids)
        self.assertNotIn("BTC-USDT", self.ex._last_funding_fee_payment_ts)
        with manager.get_new_session() as session:
            self.assertEqual(0, session.query(FundingPayment).count())

        self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        with manager.get_new_session() as session:
            rows = session.query(FundingPayment).order_by(FundingPayment.timestamp).all()
            self.assertEqual(["4101", "4102"], [row.payment_id for row in rows])
            self.assertEqual([-2.5, 1.5], [row.amount for row in rows])
            self.assertEqual([0.0, 0.0], [row.rate for row in rows])

    async def test_native_recorder_connection_failure_keeps_payment_pending(self):
        manager, _ = self._start_funding_recorder()
        self.ex._fetch_funding_payments = AsyncMock(return_value=[(4201, 1792886400.0, 1792886400000, Decimal("-1"))])
        self.ex._fetch_historical_funding_rate = AsyncMock(return_value=None)
        with patch.object(
            manager, "get_new_session", side_effect=OperationalError("connect", {}, RuntimeError("offline"))
        ):
            self.assertFalse(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        self.assertFalse(self.ex._processed_funding_ledger_ids)
        self.assertNotIn("BTC-USDT", self.ex._last_funding_fee_payment_ts)
        self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        with manager.get_new_session() as session:
            self.assertEqual("4201", session.query(FundingPayment).one().payment_id)

    async def test_missing_recorder_does_not_acknowledge_payment(self):
        self.ex._fetch_funding_payments = AsyncMock(return_value=[(4301, 1792886400.0, 1792886400000, Decimal("-1"))])
        self.ex._fetch_historical_funding_rate = AsyncMock(return_value=None)
        with patch.object(C, "FUNDING_RECORDING_TIMEOUT", 0.01):
            self.assertFalse(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        self.assertFalse(self.ex._processed_funding_ledger_ids)
        self.assertNotIn("BTC-USDT", self.ex._last_funding_fee_payment_ts)
        manager, _ = self._start_funding_recorder()
        self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        with manager.get_new_session() as session:
            self.assertEqual(1, session.query(FundingPayment).count())

    async def test_restart_restores_only_persisted_cursor_and_retries_failed_payment(self):
        manager, recorder = self._start_funding_recorder()
        payments = [
            (4401, 1792886400.0, 1792886400000, Decimal("-1")),
            (4402, 1792915200.0, 1792915200000, Decimal("-2")),
        ]
        self.ex._fetch_funding_payments = AsyncMock(return_value=payments)
        self.ex._fetch_historical_funding_rate = AsyncMock(return_value=None)
        commits = 0

        def fail_second_commit(connection):
            nonlocal commits
            commits += 1
            if commits == 2:
                raise OperationalError("COMMIT", {}, RuntimeError("injected disk failure"))

        event.listen(manager.engine, "commit", fail_second_commit)
        try:
            self.assertFalse(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        finally:
            event.remove(manager.engine, "commit", fail_second_commit)
        recorder.stop()
        restarted = BitfinexPerpetualDerivative("key", "secret", trading_pairs=["BTC-USDT"])
        restarted._set_trading_pair_symbol_map(bidict({"tBTCF0:USTF0": "BTC-USDT"}))
        self._start_funding_recorder(exchange=restarted, manager=manager)
        self.assertEqual({4401}, restarted._processed_funding_ledger_ids)
        self.assertEqual(1792886400.0, restarted._last_funding_fee_payment_ts["BTC-USDT"])
        restarted._fetch_funding_payments = AsyncMock(return_value=payments)
        restarted._fetch_historical_funding_rate = AsyncMock(return_value=None)
        self.assertTrue(await restarted._update_funding_payment("BTC-USDT", fire_event_on_new=False))
        restarted._fetch_funding_payments.assert_not_awaited()
        self.assertTrue(await restarted._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        restarted._fetch_historical_funding_rate.assert_awaited_once()
        with manager.get_new_session() as session:
            self.assertEqual({"4401", "4402"}, {row.payment_id for row in session.query(FundingPayment).all()})

    async def test_native_recorder_adopts_legacy_payment_before_using_venue_id(self):
        manager, _ = self._start_funding_recorder()
        with manager.get_new_session() as session, session.begin():
            session.add(
                FundingPayment(
                    timestamp=1792886400.0,
                    config_file_path="funding_test.yml",
                    market=self.ex.display_name,
                    symbol="BTC-USDT",
                    amount=-1,
                    rate=None,
                )
            )
        self.ex._fetch_funding_payments = AsyncMock(
            return_value=[
                (4501, 1792886400.0, 1792886400000, Decimal("-1")),
                (4502, 1792886400.0, 1792886400000, Decimal("-1")),
            ]
        )
        self.ex._fetch_historical_funding_rate = AsyncMock(return_value=None)
        self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        with manager.get_new_session() as session:
            self.assertEqual({"4501", "4502"}, {row.payment_id for row in session.query(FundingPayment).all()})

    async def test_funding_recovery_searches_past_full_page_of_other_pairs(self):
        manager, _ = self._start_funding_recorder()
        page = [
            [
                5000 + i,
                "USTF0",
                "margin",
                1792886400000 - i * 1000,
                None,
                "-1",
                "100",
                None,
                "Derivatives funding payment on tETHF0:USTF0",
            ]
            for i in range(C.FUNDING_LEDGER_PAGE_SIZE)
        ]
        missed = [
            4601,
            "USTF0",
            "margin",
            page[-1][3] - 1000,
            None,
            "-2.5",
            "100",
            None,
            "Derivatives funding payment on tBTCF0:USTF0",
        ]
        self.ex._api_post = AsyncMock(side_effect=[page, [page[-1], missed]])
        self.ex._fetch_historical_funding_rate = AsyncMock(return_value=None)
        self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        self.assertEqual(page[-1][3], self.ex._api_post.await_args_list[1].kwargs["data"]["end"])
        with manager.get_new_session() as session:
            self.assertEqual("4601", session.query(FundingPayment).one().payment_id)

    async def test_budget_checker_integration(self):
        checker = self.ex.budget_checker
        self.assertIsInstance(checker, PerpetualBudgetChecker)
        self.ex._account_balances["USDT"] = Decimal("10000")
        self.ex._account_available_balances["USDT"] = Decimal("10000")
        candidate = PerpetualOrderCandidate(
            trading_pair="BTC-USDT",
            is_maker=True,
            order_type=OrderType.LIMIT,
            order_side=TradeType.BUY,
            amount=Decimal("0.1"),
            price=Decimal("60000"),
            leverage=Decimal("10"),
        )
        adjusted = checker.adjust_candidate(candidate)
        self.assertEqual(Decimal("0.1"), adjusted.amount)

    def _open_candidate(self):
        return PerpetualOrderCandidate(
            trading_pair="BTC-USDT",
            is_maker=True,
            order_type=OrderType.LIMIT,
            order_side=TradeType.BUY,
            amount=Decimal("0.1"),
            price=Decimal("60000"),
            leverage=Decimal("10"),
        )

    async def _reject_open_before_network(self):
        self.ex._api_post = AsyncMock()
        with patch.object(
            BitfinexPerpetualDerivative, "ready", new_callable=unittest.mock.PropertyMock, return_value=True
        ):
            with self.assertRaises(BitfinexAPIError):
                await self.ex._place_order(
                    "901",
                    "BTC-USDT",
                    Decimal("0.01"),
                    TradeType.BUY,
                    OrderType.LIMIT,
                    Decimal("60000"),
                    position_action=PositionAction.OPEN,
                )
        self.ex._api_post.assert_not_called()

    def _watch_calc(self):
        data_source = self.ex._user_stream_tracker.data_source
        data_source.authenticated = True
        data_source.request_wallet_calculation = unittest.mock.MagicMock()
        return data_source

    async def test_bal01_null_available_is_not_budget_and_blocks_open(self):
        data_source = self._watch_calc()
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "100", 0, "80"]])
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
        self.assertEqual(Decimal("20"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.assertEqual(Decimal("80"), self.ex._last_known_available["USDT"])
        self.assertIn("USDT", self.ex._unknown_available)
        self.assertEqual(Decimal("0"), self.ex.budget_checker.adjust_candidate(self._open_candidate()).amount)
        data_source.request_wallet_calculation.assert_called_with("USTF0")
        await self._reject_open_before_network()

    async def test_bal02_null_updates_do_not_invent_available(self):
        self.ex._account_balances.clear()
        self.ex._account_available_balances.clear()
        self.ex._unknown_available.clear()
        self.ex._last_known_available.clear()
        await self.ex._process_user_event([0, "ws", [["margin", "USTF0", "10", 0, None]]])
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.assertNotIn("USDT", self.ex._last_known_available)
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "40", 0, None]])
        self.assertEqual(Decimal("40"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "40", 0, None]])
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "40", 0, "15"]])
        await self.ex._process_user_event([0, "wu", ["margin", "BTCF0", "1", 0, None]])
        self.assertNotIn("USDT", self.ex._unknown_available)
        self.assertIn("BTC", self.ex._unknown_available)
        self.assertEqual(Decimal("15"), self.ex.get_available_balance("USDT"))
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("BTC"))

    async def test_bal03_finite_available_restores_open_without_extra_calc(self):
        data_source = self._watch_calc()
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
        data_source.request_wallet_calculation.reset_mock()
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, "15"]])
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, "15"]])
        self.assertEqual(Decimal("15"), self.ex.get_available_balance("USDT"))
        self.assertNotIn("USDT", self.ex._unknown_available)
        data_source.request_wallet_calculation.assert_not_called()
        self.ex._api_post = AsyncMock(
            return_value=[1700000000000, "on-req", None, None, [deriv_order_row(cid=902)], None, "SUCCESS", ""]
        )
        with patch.object(
            BitfinexPerpetualDerivative, "ready", new_callable=unittest.mock.PropertyMock, return_value=True
        ):
            await self.ex._place_order(
                "902",
                "BTC-USDT",
                Decimal("0.01"),
                TradeType.BUY,
                OrderType.LIMIT,
                Decimal("60000"),
                position_action=PositionAction.OPEN,
            )
        self.ex._api_post.assert_awaited()

    async def test_bal04_known_zero_and_non_finite_available(self):
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "5", 0, "0"]])
        self.assertNotIn("USDT", self.ex._unknown_available)
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.assertEqual(Decimal("0"), self.ex.budget_checker.adjust_candidate(self._open_candidate()).amount)
        for bad in ("NaN", "Infinity", "-Infinity", "nope"):
            with self.subTest(bad=bad):
                await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "5", 0, bad]])
                self.assertIn("USDT", self.ex._unknown_available)
                self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
                await self._reject_open_before_network()

    async def test_bal05_late_rest_snapshot_cannot_clear_unknown_available(self):
        started, response = asyncio.Event(), asyncio.get_running_loop().create_future()

        async def request(**kwargs):
            started.set()
            return await response

        self.ex._api_post = AsyncMock(side_effect=request)
        pending = asyncio.create_task(self.ex._update_balances())
        await asyncio.wait_for(started.wait(), 1)
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
        response.set_result([["margin", "USTF0", "100", 0, "80"]])
        self.assertFalse(await asyncio.wait_for(pending, 1))
        self.assertEqual(Decimal("20"), self.ex.get_balance("USDT"))
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.assertIn("USDT", self.ex._unknown_available)

    async def test_bal06_previous_epoch_cannot_authorize_open(self):
        data_source = self.ex._user_stream_tracker.data_source
        data_source.authenticated = True
        data_source.epoch = 2
        await self.ex._process_user_event({"event": "bitfinex_authenticated"}, event_epoch=2)
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.assertIn("USDT", self.ex._unknown_available)
        self.assertEqual(Decimal("1000"), self.ex._last_known_available["USDT"])
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "100", 0, "80"]], event_epoch=1)
        self.ex._user_stream_tracker.user_stream.put_nowait(
            {"epoch": 1, "data": [0, "wu", ["margin", "USTF0", "100", 0, "80"]]}
        )
        listener = asyncio.create_task(self.ex._user_stream_event_listener())
        await asyncio.sleep(0.05)
        listener.cancel()
        await asyncio.gather(listener, return_exceptions=True)
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.assertIn("USDT", self.ex._unknown_available)
        await self._reject_open_before_network()
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "100", 0, "15"]], event_epoch=2)
        self.assertEqual(Decimal("15"), self.ex.get_available_balance("USDT"))
        self.assertNotIn("USDT", self.ex._unknown_available)

    async def test_bal07_unknown_available_during_throttler_wait_sends_nothing(self):
        self.order.exchange_order_id = None
        self._start_funding_recorder()
        throttling, release = asyncio.Event(), asyncio.Event()

        @asynccontextmanager
        async def delayed_slot(limit_id):
            throttling.set()
            await release.wait()
            yield

        async with local_http_api([]) as requests:
            with (
                patch.object(self.ex._throttler, "execute_task", side_effect=delayed_slot),
                patch.object(
                    BitfinexPerpetualDerivative,
                    "ready",
                    new_callable=unittest.mock.PropertyMock,
                    return_value=True,
                ),
            ):
                pending = asyncio.create_task(self.ex._place_order_and_process_update(self.order))
                try:
                    await asyncio.wait_for(throttling.wait(), 1)
                    await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
                    release.set()
                    await asyncio.wait_for(pending, 1)
                    self.assertEqual([], requests)
                    self.assertNotIn("123", self.ex._submission_unknown)
                    self.assertEqual(OrderState.FAILED, self.order.current_state)
                finally:
                    release.set()
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)
                    await self.ex._web_assistants_factory.close()

    async def test_bal08_unknown_available_allows_healthy_close_only(self):
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
        response = [1700000000000, "on-req", None, None, [deriv_order_row(cid=903)], None, "SUCCESS", ""]
        self.ex._api_post = AsyncMock(return_value=response)
        with patch.object(BitfinexPerpetualDerivative, "_is_user_stream_initialized", return_value=True):
            await self.ex._place_order(
                "903",
                "BTC-USDT",
                Decimal("0.01"),
                TradeType.SELL,
                OrderType.LIMIT,
                Decimal("60000"),
                position_action=PositionAction.CLOSE,
            )
        self.assertEqual(1, self.ex._api_post.await_count)
        with patch.object(BitfinexPerpetualDerivative, "_is_user_stream_initialized", return_value=False):
            with self.assertRaises(BitfinexAPIError):
                await self.ex._place_order(
                    "904",
                    "BTC-USDT",
                    Decimal("0.01"),
                    TradeType.SELL,
                    OrderType.LIMIT,
                    Decimal("60000"),
                    position_action=PositionAction.CLOSE,
                )
        self.assertEqual(1, self.ex._api_post.await_count)

    async def test_unknown_available_healthy_close_submits_signed_reduce_only(self):
        # Unknown collateral must not block CLOSE. LIMIT and MARKET use ReduceOnly (1024).
        # LIMIT_MAKER uses ReduceOnly|PostOnly (5120). Auth signs the exact wire body.
        self._start_funding_recorder()
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
        self.assertIn("USDT", self.ex._unknown_available)
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        data_source = self.ex._user_stream_tracker.data_source
        self.ex._private_ready = True
        data_source.authenticated = True
        data_source._ws_assistant = MagicMock(last_recv_time=time.time())
        self.assertTrue(self.ex._is_user_stream_initialized())

        cases = (
            ("901", OrderType.LIMIT, C.REDUCE_ONLY),
            ("902", OrderType.MARKET, C.REDUCE_ONLY),
            ("903", OrderType.LIMIT_MAKER, C.POST_ONLY_REDUCE_ONLY),
        )
        responses = []
        for client_order_id, _, _ in cases:
            row = deriv_order_row(cid=int(client_order_id))
            row[0] = 700 + int(client_order_id)
            responses.append((200, [1700000000000, "on-req", None, None, [row], None, "SUCCESS", ""]))
        self.ex._auth._nonce_provider = lambda: 100

        async with local_http_api(responses) as requests:
            try:
                for client_order_id, order_type, flags in cases:
                    order = PerpetualDerivativeInFlightOrder(
                        client_order_id=client_order_id,
                        trading_pair="BTC-USDT",
                        order_type=order_type,
                        trade_type=TradeType.SELL,
                        amount=Decimal("0.01"),
                        price=Decimal("60000"),
                        creation_timestamp=1700000000.0,
                        leverage=10,
                        position=PositionAction.CLOSE,
                    )
                    self.ex._order_tracker.start_tracking_order(order)
                    venue_id = await self.ex._place_order_and_process_update(order)
                    self.assertEqual(str(700 + int(client_order_id)), venue_id)
                    self.assertNotIn(client_order_id, self.ex._submission_unknown)
                    self.assertEqual(OrderState.OPEN, order.current_state)
                self.assertEqual(["100", "101", "102"], [request["headers"]["bfx-nonce"] for request in requests])
                for request, (client_order_id, order_type, flags) in zip(requests, cases):
                    body = json.loads(request["data"])
                    self.assertEqual(flags, body["flags"])
                    self.assertEqual(int(client_order_id), body["cid"])
                    self.assertEqual("-0.01", body["amount"])
                    self.assertEqual("MARKET" if order_type is OrderType.MARKET else "LIMIT", body["type"])
                    self.assertEqual("key", request["headers"]["bfx-apikey"])
                    payload = f"/api{C.SUBMIT}{request['headers']['bfx-nonce']}{request['data']}"
                    expected = hmac.new(b"secret", payload.encode(), hashlib.sha384).hexdigest()
                    self.assertEqual(expected, request["headers"]["bfx-signature"])
                self.assertIn("USDT", self.ex._unknown_available)
                self.assertEqual(set(), self.ex._submission_unknown)
            finally:
                await self.ex._web_assistants_factory.close()

    async def test_unknown_available_during_private_lock_wait_sends_nothing(self):
        self.order.exchange_order_id = None
        self._start_funding_recorder()
        started = asyncio.Event()
        original_post = self.ex._api_post

        async def observed_post(**kwargs):
            started.set()
            return await original_post(**kwargs)

        async with local_http_api([]) as requests:
            with (
                patch.object(self.ex, "_api_post", side_effect=observed_post),
                patch.object(
                    BitfinexPerpetualDerivative, "ready", new_callable=unittest.mock.PropertyMock, return_value=True
                ),
            ):
                async with self.ex._private_request_lock:
                    pending = asyncio.create_task(self.ex._place_order_and_process_update(self.order))
                    await asyncio.wait_for(started.wait(), 1)
                    await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
                try:
                    await asyncio.wait_for(pending, 1)
                    self.assertEqual([], requests)
                    self.assertNotIn("123", self.ex._submission_unknown)
                    self.assertEqual(OrderState.FAILED, self.order.current_state)
                finally:
                    pending.cancel()
                    await asyncio.gather(pending, return_exceptions=True)
                    await self.ex._web_assistants_factory.close()

    async def test_bal09_missing_wallet_does_not_keep_positive_budget(self):
        data_source = self._watch_calc()
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
        self.assertGreaterEqual(data_source.request_wallet_calculation.call_count, 1)
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.assertIn("USDT", self.ex._unknown_available)
        await self.ex._process_user_event([0, "ws", []])
        self.assertNotIn("USDT", self.ex._account_available_balances)
        self.assertNotIn("USDT", self.ex._unknown_available)
        self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
        self.assertFalse(self.ex._collateral_is_known("BTC-USDT"))
        await self._reject_open_before_network()

    async def test_snapshot_removal_clears_wallet_without_valid_total_and_cancels_calc(self):
        data_source = self._watch_calc()
        data_source.notify_wallet_known = MagicMock()
        self.ex._account_balances.clear()
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", None, 0, "15"]])
        await self.ex._process_user_event([0, "wu", ["margin", "BTCF0", "1", 0, None]])
        data_source.notify_wallet_known.reset_mock()
        await self.ex._process_user_event([0, "ws", []])
        self.assertEqual({}, self.ex._account_available_balances)
        self.assertEqual(set(), self.ex._unknown_available)
        self.assertEqual({}, self.ex._last_known_available)
        self.assertEqual(
            {"USTF0", "BTCF0"},
            {args[0] for args, _ in data_source.notify_wallet_known.call_args_list},
        )
        self.assertFalse(self.ex._collateral_is_known("BTC-USDT"))

    async def test_queued_auth_does_not_invalidate_current_epoch_rest_balance_twice(self):
        data_source = self.ex._user_stream_tracker.data_source
        data_source.epoch = 1
        await self.ex._process_user_event({"event": "bitfinex_authenticated"}, event_epoch=1)
        self.ex._api_post = AsyncMock(return_value=[["margin", "USTF0", "20", 0, "15"]])
        self.assertTrue(await self.ex._update_balances())
        await self.ex._process_user_event({"event": "bitfinex_authenticated"}, event_epoch=1)
        self.assertEqual(Decimal("15"), self.ex.get_available_balance("USDT"))
        self.assertTrue(self.ex._collateral_is_known("BTC-USDT"))

    async def test_repeated_reconnect_preserves_diagnostic_balance_when_already_unknown(self):
        await self.ex._process_user_event([0, "wu", ["margin", "USTF0", "20", 0, None]])
        for epoch in (1, 2):
            self.ex._user_stream_tracker.data_source.epoch = epoch
            await self.ex._process_user_event({"event": "bitfinex_authenticated"}, event_epoch=epoch)
            self.assertEqual(Decimal("1000"), self.ex._last_known_available["USDT"])
            self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
            self.assertIn("USDT", self.ex._unknown_available)

    async def test_calc_rate_wait_does_not_block_native_private_events(self):
        data_source = self.ex._user_stream_tracker.data_source
        data_source.authenticated = True
        data_source._ws_assistant = AsyncMock()
        throttling, release = asyncio.Event(), asyncio.Event()

        @asynccontextmanager
        async def delayed_slot(limit_id):
            throttling.set()
            await release.wait()
            yield

        with patch.object(data_source._calc_throttler, "execute_task", side_effect=delayed_slot):
            data_source.request_wallet_calculation("USTF0")
            worker = asyncio.create_task(data_source._calc_worker(data_source.epoch, data_source._ws_assistant))
            listener = asyncio.create_task(self.ex._user_stream_event_listener())
            try:
                await asyncio.wait_for(throttling.wait(), 1)
                for event in (
                    [0, "wu", ["margin", "USTF0", "20", 0, None]],
                    [0, "pn", deriv_position_row()],
                    [0, "tu", deriv_trade_row()],
                ):
                    self.ex._user_stream_tracker.user_stream.put_nowait({"epoch": data_source.epoch, "data": event})
                await asyncio.wait_for(self.order.completely_filled_event.wait(), 1)
                self.assertEqual(Decimal("0"), self.ex.get_available_balance("USDT"))
                self.assertEqual(Decimal("0.5"), self.ex.account_positions["BTC-USDT"].amount)
                self.assertEqual(Decimal("0.01"), self.order.executed_amount_base)
                self.assertIn("77", self.order.order_fills)
                data_source._ws_assistant.send.assert_not_awaited()
            finally:
                listener.cancel()
                worker.cancel()
                await asyncio.gather(listener, worker, return_exceptions=True)

    def _status_history_row(self, mts, rate, next_mts=None):
        row = [None] * 23
        row[0] = mts
        row[7] = mts + 8 * 60 * 60 * 1000 if next_mts is None else next_mts
        row[8] = "0.0002"
        row[11] = rate
        row[14] = "60000"
        return row

    async def test_fix02_status_history_samples_are_not_payment_rates(self):
        ledger_mts = 1792886400000
        day_ms = 24 * 60 * 60 * 1000
        hour_ms = 60 * 60 * 1000
        cases = {
            "thirty_days_older": [self._status_history_row(ledger_mts - 30 * day_ms, "0.0001")],
            "after_event": [self._status_history_row(ledger_mts + 1000, "0.0001")],
            "empty": [],
            "corrupt": [[None] * 3, "bad", None],
            "nan": [self._status_history_row(ledger_mts, "NaN")],
            "infinity": [self._status_history_row(ledger_mts, "Infinity")],
            "other_window": [self._status_history_row(ledger_mts - 9 * hour_ms, "-0.0004", ledger_mts + day_ms)],
            "on_boundary": [self._status_history_row(ledger_mts, "0", ledger_mts)],
            "before_boundary": [self._status_history_row(ledger_mts - 1, "0.00015", ledger_mts)],
            "after_boundary": [self._status_history_row(ledger_mts + 1, "-0.0001", ledger_mts)],
            "delayed_posting": [
                self._status_history_row(ledger_mts - 3 * hour_ms, "0.00015", ledger_mts - 2 * hour_ms)
            ],
            "zero_sample": [self._status_history_row(ledger_mts, "0")],
            "negative_sample": [self._status_history_row(ledger_mts, "-0.00025")],
        }
        for name, payload in cases.items():
            with self.subTest(name=name):
                self.ex._api_get = AsyncMock(return_value=payload)
                rate = await self.ex._fetch_historical_funding_rate("tBTCF0:USTF0", ledger_mts)
                self.assertIsNone(rate)

    async def test_fix02_unknown_rate_keeps_amount_as_sql_null(self):
        manager, _ = self._start_funding_recorder()
        ledger_mts = 1792886400000
        self.ex._api_post = AsyncMock(
            return_value=[
                [
                    5101,
                    "USTF0",
                    "margin",
                    ledger_mts,
                    None,
                    "-2.5",
                    "100",
                    None,
                    "Derivatives funding payment on tBTCF0:USTF0",
                ]
            ]
        )
        old = self._status_history_row(ledger_mts - 30 * 24 * 60 * 60 * 1000, "0.0001")
        self.ex._api_get = AsyncMock(return_value=[old])
        events = EventLogger()
        self.ex.add_listener(MarketEvent.FundingPaymentCompleted, events)
        self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        self.assertIsNone(events.event_log[-1].funding_rate)
        self.assertEqual(Decimal("-2.5"), events.event_log[-1].amount)
        with manager.get_new_session() as session:
            row = session.query(FundingPayment).one()
            self.assertIsNone(row.rate)
            self.assertEqual(-2.5, row.amount)
            self.assertEqual("5101", row.payment_id)

    async def test_public_history_error_keeps_funding_payment_amount_and_id(self):
        manager, _ = self._start_funding_recorder()
        self.ex._fetch_funding_payments = AsyncMock(
            return_value=[(5102, 1792886400.0, 1792886400000, Decimal("-1.25"))]
        )
        self.ex._api_get = AsyncMock(side_effect=IOError("public history unavailable"))
        events = EventLogger()
        self.ex.add_listener(MarketEvent.FundingPaymentCompleted, events)
        self.assertTrue(await self.ex._update_funding_payment("BTC-USDT", fire_event_on_new=True))
        self.assertIsNone(events.event_log[-1].funding_rate)
        self.assertEqual(Decimal("-1.25"), events.event_log[-1].amount)
        with manager.get_new_session() as session:
            row = session.query(FundingPayment).one()
            self.assertIsNone(row.rate)
            self.assertEqual(-1.25, row.amount)
            self.assertEqual("5102", row.payment_id)


class NativeDiscoveryTests(unittest.TestCase):
    def test_all_connector_settings_discovers_bitfinex_perpetual(self):
        settings = AllConnectorSettings.create_connector_settings()
        self.assertIn("bitfinex_perpetual", settings)
        setting = settings["bitfinex_perpetual"]
        self.assertEqual("bitfinex_perpetual", setting.name)
        self.assertEqual("BitfinexPerpetualDerivative", setting.class_name())
        self.assertIn("BTC-USDT", setting.example_pair)


if __name__ == "__main__":
    unittest.main()
