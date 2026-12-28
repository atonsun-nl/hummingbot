"""Run with a compiled Hummingbot runtime; all HTTP responses are mocked."""

import asyncio
import time
import unittest
from contextlib import ExitStack
from decimal import Decimal
from types import SimpleNamespace
from types import MethodType
from unittest.mock import AsyncMock, Mock, patch

try:
    from hummingbot.core.event.event_listener import EventListener
except ModuleNotFoundError:
    NATIVE_AVAILABLE = False
else:
    NATIVE_AVAILABLE = True
    from bidict import bidict

    from hummingbot.connector.derivative.binance_perpetual.binance_perpetual_derivative import BinancePerpetualDerivative
    from hummingbot.connector.derivative.bitget_perpetual.bitget_perpetual_derivative import BitgetPerpetualDerivative
    from hummingbot.connector.derivative.bybit_perpetual.bybit_perpetual_derivative import BybitPerpetualDerivative
    from hummingbot.core.data_type.common import OrderType, PositionAction, TradeType
    from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, OrderUpdate
    from hummingbot.core.data_type.in_flight_order import TradeUpdate
    from hummingbot.core.data_type.order_book import OrderBook
    from hummingbot.core.data_type.order_book_row import OrderBookRow
    from hummingbot.core.data_type.order_book_message import OrderBookMessage, OrderBookMessageType
    from hummingbot.core.data_type.order_book_tracker import OrderBookTracker
    from hummingbot.core.data_type.trade_fee import AddedToCostTradeFee
    from hummingbot.core.event.event_forwarder import EventForwarder
    from hummingbot.core.event.events import MarketEvent
    from hummingbot.core.web_assistant.connections.rest_connection import RESTConnection
    from scripts.xemm_perp_v4.config import XEMMPerpTieredScannerConfig
    from scripts.xemm_perp_v4.hedge_manager import HedgeManager
    from scripts.xemm_perp_v4.main import XEMMPerpTieredScanner
    from scripts.xemm_perp_v4.perp_executor import PerpXEMMExecutor
    from scripts.xemm_perp_v4.spread_engine import SpreadEngine


D = Decimal
PAIR = "TEST-USDT"


@unittest.skipUnless(NATIVE_AVAILABLE, "Requires compiled Hummingbot Cython modules")
class NativeContractsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        # Fail closed even if a connector's factory makes another connection.
        network = patch("aiohttp.ClientSession._request", new=AsyncMock(side_effect=AssertionError("Unexpected network I/O")))
        network.start()
        self.addCleanup(network.stop)

    def connector(self, venue):
        if venue == "bitget":
            connector = BitgetPerpetualDerivative(bitget_perpetual_api_key="test", bitget_perpetual_secret_key="test",
                                                  bitget_perpetual_passphrase="test", trading_pairs=[PAIR])
        elif venue == "bybit":
            connector = BybitPerpetualDerivative(bybit_perpetual_api_key="test", bybit_perpetual_secret_key="test",
                                                 trading_pairs=[PAIR])
        else:
            connector = BinancePerpetualDerivative(binance_perpetual_api_key="test", binance_perpetual_api_secret="test",
                                                   trading_pairs=[PAIR])
        connector._set_trading_pair_symbol_map(bidict({"TESTUSDT": PAIR}))
        connector._time_synchronizer.add_time_offset_ms_sample(0)
        return connector

    def entry_executor(self, maker_pair=PAIR):
        from hummingbot.strategy_v2.executors.data_types import ConnectorPair
        from hummingbot.strategy_v2.executors.xemm_executor.data_types import XEMMExecutorConfig
        connectors = {"maker": self.connector("bybit"), "taker": self.connector("binance")}
        config = XEMMPerpTieredScannerConfig(maker_connector="maker", taker_connector="taker")
        strategy = SimpleNamespace(config=config, connectors=connectors, current_timestamp=1,
                                   _is_stop_triggered=True, cancel=Mock(), logger=lambda: Mock(),
                                   _terminal_order_events={}, _entry_reservations={})
        executor = PerpXEMMExecutor(strategy, XEMMExecutorConfig(
            timestamp=0, buying_market=ConnectorPair(connector_name="maker", trading_pair=maker_pair),
            selling_market=ConnectorPair(connector_name="taker", trading_pair=PAIR),
            maker_side=TradeType.BUY, order_amount=D("0.15"), target_profitability=D("0.001"),
            min_profitability=D("0.001"), max_profitability=D("0.004")))
        strategy.executor_orchestrator = SimpleNamespace(active_executors={"main": [executor]})
        strategy._hedge_manager = HedgeManager(config, connectors, Mock(), Mock(), Mock())
        strategy._reconcile_native_order = MethodType(XEMMPerpTieredScanner._reconcile_native_order, strategy)
        strategy._close_order_for_recovery = MethodType(XEMMPerpTieredScanner._close_order_for_recovery, strategy)
        return strategy, executor, connectors

    async def test_native_not_found_transition_never_releases_close_reservation(self):
        connector = self.connector("bybit")
        hm = HedgeManager(XEMMPerpTieredScannerConfig(), {"bybit": connector}, Mock(), Mock(), Mock())
        hm.completed_hedges["e1"] = dict(eid="e1", pair=PAIR, amount=D("1"), maker_cn="bybit",
                                         taker_cn="bybit", maker_side=TradeType.BUY)
        order = InFlightOrder(client_order_id="lost-close", exchange_order_id="x", trading_pair=PAIR,
                              order_type=OrderType.MARKET, trade_type=TradeType.SELL,
                              amount=D("1"), price=D("100"), creation_timestamp=0, initial_state=OrderState.OPEN)
        connector._order_tracker.start_tracking_order(order)
        hm._register_close_order(order.client_order_id, "e1", "maker", False, D("1"), D("100"), 0)
        observed = []
        def failed(event):
            hm.record_close_failure(event.order_id, 1)
            hm._reconcile_close_orders(1)  # Reentrant reconciliation while still inside the native event.
            observed.append(hm._order_reserved(event.order_id, hm.close_order_index[event.order_id]))
        listener = EventForwarder(failed)
        connector.add_listener(MarketEvent.OrderFailure, listener)
        for _ in range(connector._order_tracker.lost_order_count_limit + 1):
            await connector._order_tracker.process_order_not_found(order.client_order_id)
        hm._reconcile_close_orders(2)
        self.assertEqual(observed, [D("1")])
        self.assertIn(order.client_order_id, connector._order_tracker.lost_orders)
        self.assertFalse(hm.close_order_index[order.client_order_id]["terminal"])
        await connector._order_tracker.process_order_not_found(order.client_order_id)
        self.assertNotIn(order.client_order_id, connector._order_tracker.lost_orders)
        hm._reconcile_close_orders(3)
        self.assertEqual(hm._order_reserved(order.client_order_id, hm.close_order_index[order.client_order_id]), D("1"))
        connector.sell = Mock()
        self.assertIsNone(hm._send_close("e1", hm.completed_hedges["e1"], "maker", D("1"), 2))
        connector.sell.assert_not_called()

    def test_pending_pnl_survives_database_restart_and_finalizes_once(self):
        import json
        import subprocess
        import sys
        import tempfile
        import textwrap
        from pathlib import Path
        import hummingbot.core.event.event_listener as native_event

        compiled = str(Path(native_event.__file__).parents[3])
        bootstrap = """
import sys
from pathlib import Path
from importlib.machinery import EXTENSION_SUFFIXES
from importlib.util import spec_from_file_location
sys.path[:] = PATHS
compiled = Path(COMPILED)
class Extensions:
    @staticmethod
    def find_spec(fullname, path=None, target=None):
        if fullname.startswith("hummingbot."):
            stem=compiled.joinpath(*fullname.split("."))
            for suffix in EXTENSION_SUFFIXES:
                p=stem.with_name(stem.name+suffix)
                if p.is_file(): return spec_from_file_location(fullname,p)
sys.meta_path.insert(0, Extensions())
"""
        bootstrap = textwrap.dedent(bootstrap).replace("PATHS", repr(sys.path)).replace("COMPILED", repr(compiled))
        body = """
import json
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import Mock
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from hummingbot.connector.markets_recorder import MarketsRecorder
from hummingbot.model.market_state import MarketState
from hummingbot.core.data_type.common import TradeType
from scripts.xemm_perp_v4.config import XEMMPerpTieredScannerConfig
from scripts.xemm_perp_v4.hedge_manager import HedgeManager
engine=create_engine("sqlite:///" + sys.argv[1])
MarketState.__table__.create(engine, checkfirst=True)
recorder=MarketsRecorder.__new__(MarketsRecorder)
recorder._sql_manager=SimpleNamespace(get_new_session=sessionmaker(bind=engine))
recorder._config_file_path="xemm-test.yml"
hm=HedgeManager(XEMMPerpTieredScannerConfig(), {}, Mock(), Mock(), Mock())
hm._accounting_recorder=recorder
hm.stopping=True
if sys.argv[2]=="save":
    hm.completed_hedges["cycle"]=dict(
        eid="cycle", pair="TEST-USDT", amount=D("1"), maker_amount=D("1"), taker_amount=D("1"),
        created=0, maker_cn="lighter_perpetual", taker_cn="binance_perpetual",
        maker_side=TradeType.BUY, maker_entry=D("100"), taker_entry=D("101"), entry_fee_quote=D("0"))
    hm.close_fills["cycle"]={"maker":dict(base=D("1"),notional=D("102"),fee=D("0")),
                             "taker":dict(base=D("1"),notional=D("100"),fee=D("0"))}
    hm._quote_rates=Mock(side_effect=ValueError("FX unavailable"))
else:
    recorder.restore_market_states(recorder._config_file_path, hm)
    hm._quote_rates=lambda info:(D("0.98"),D("1"))
hm._try_settle(100)
print(json.dumps({"count":hm.realized_hedge_count,"net":str(hm.realized_pnl_quote_total),
                  "pending":len(hm.settling)}))
engine.dispose()
"""
        with tempfile.TemporaryDirectory() as temp:
            database = str(Path(temp) / "accounting.sqlite")
            outputs = []
            for action in ("save", "restore", "restore"):
                result = subprocess.run(
                    [sys.executable, "-B", "-c", bootstrap + textwrap.dedent(body), database, action],
                    check=True, capture_output=True, text=True, timeout=90)
                outputs.append(json.loads(result.stdout.strip().splitlines()[-1]))
        self.assertEqual({"count": 0, "net": "0", "pending": 1}, outputs[0])
        self.assertEqual(1, outputs[1]["count"])
        self.assertEqual(D("2.96"), D(outputs[1]["net"]))
        self.assertEqual(0, outputs[1]["pending"])
        self.assertEqual(outputs[1], outputs[2])

    async def test_small_hedge_residual_is_handed_to_manager(self):
        from hummingbot.core.event.events import OrderCancelledEvent, OrderFilledEvent
        from hummingbot.strategy_v2.models.base import RunnableStatus
        from hummingbot.strategy_v2.models.executors import CloseType
        strategy, executor, connectors = self.entry_executor()
        strategy._is_stop_triggered = False
        executor._status = RunnableStatus.SHUTTING_DOWN
        executor._maker_target_complete = True
        executor._maker_filled_base = D("1")
        executor._maker_filled_quote = D("100")
        executor._unhedged_base = D("1")
        executor.get_price = Mock(return_value=D("100"))
        connectors["taker"].quantize_order_amount = Mock(side_effect=lambda pair, amount: amount)
        from hummingbot.connector.trading_rule import TradingRule
        connectors["taker"]._trading_rules[PAIR] = TradingRule(
            trading_pair=PAIR, min_order_size=D("0.001"), min_base_amount_increment=D("0.001"),
            min_price_increment=D("0.01"), min_notional_size=D("5"))
        executor.place_order = Mock(return_value="taker-open")
        self.assertEqual("taker-open", executor._flush_partial_hedge())
        executor.process_order_filled_event(0, connectors["taker"], OrderFilledEvent(
            1, "taker-open", PAIR, TradeType.SELL, OrderType.MARKET,
            D("100"), D("0.96"), AddedToCostTradeFee(), exchange_trade_id="fill"))
        for _ in range(2):
            executor.process_order_canceled_event(0, connectors["taker"], OrderCancelledEvent(2, "taker-open"))
        self.assertEqual(D("0.04"), executor._unhedged_base)
        executor.place_taker_order = Mock()
        await executor.control_shutdown_process()
        self.assertTrue(executor.is_closed)
        self.assertEqual(CloseType.POSITION_HOLD, executor.close_type)
        strategy._hedge_manager.register_completed_hedges([executor.executor_info], 1)
        info = strategy._hedge_manager.completed_hedges[str(executor.config.id)]
        self.assertEqual(D("1"), info["maker_amount"])
        self.assertEqual(D("0.96"), info["taker_amount"])
        executor.place_taker_order.assert_not_called()

    async def test_cancelled_maker_with_dust_finishes_even_when_partial_hedging_disabled(self):
        from hummingbot.connector.trading_rule import TradingRule
        from hummingbot.core.event.events import OrderCancelledEvent, OrderFilledEvent
        from hummingbot.strategy_v2.models.base import RunnableStatus
        from hummingbot.strategy_v2.models.executors import CloseType, TrackedOrder

        for enabled in (True, False):
            with self.subTest(partial_fill_hedge_enabled=enabled):
                strategy, executor, connectors = self.entry_executor()
                strategy._is_stop_triggered = False
                strategy.config.partial_fill_hedge_enabled = enabled
                executor._status = RunnableStatus.RUNNING
                executor.get_price = Mock(return_value=D("100"))
                executor.place_order = Mock()
                connectors["taker"]._trading_rules[PAIR] = TradingRule(
                    trading_pair=PAIR, min_order_size=D("0.05"), min_base_amount_increment=D("0.001"))
                executor.maker_order = executor._maker_orders["child"] = TrackedOrder(order_id="child")
                executor.process_order_filled_event(0, connectors["maker"], OrderFilledEvent(
                    1, "child", PAIR, TradeType.BUY, OrderType.LIMIT_MAKER,
                    D("100"), D("0.04"), AddedToCostTradeFee(), exchange_trade_id="partial"))
                executor.process_order_canceled_event(0, connectors["maker"], OrderCancelledEvent(2, "child"))
                await executor.create_maker_order()
                self.assertTrue(executor.is_closed)
                self.assertEqual(CloseType.POSITION_HOLD, executor.close_type)
                self.assertEqual(D("0.04"), executor.executor_info.custom_info["maker_filled_base"])
                executor.place_order.assert_not_called()

    async def test_resting_quote_uses_same_fresh_fx_in_both_directions(self):
        from hummingbot.core.rate_oracle.rate_oracle import RateOracle
        strategy, executor, _ = self.entry_executor()
        oracle = RateOracle()
        with patch.object(RateOracle, "get_instance", return_value=oracle):
            oracle.set_price("USDT-USDC", D("1"))
            oracle._price_updated_at["USDT-USDC"] = -float("inf")
            oracle.set_price("USDC-USDT", D("1.02"))
            executor.maker_connector, executor.maker_trading_pair = "lighter_perpetual", "TEST-USDC"
            executor.taker_connector, executor.taker_trading_pair = "binance_perpetual", PAIR
            self.assertEqual(D("1") / D("1.02"), await executor.get_quote_asset_conversion_rate())
            executor.maker_connector, executor.taker_connector = executor.taker_connector, executor.maker_connector
            executor.maker_trading_pair, executor.taker_trading_pair = PAIR, "TEST-USDC"
            self.assertEqual(D("1.02"), await executor.get_quote_asset_conversion_rate())
            oracle._price_updated_at["USDC-USDT"] = -float("inf")
            with self.assertRaises(ValueError):
                await executor.get_quote_asset_conversion_rate()

    async def test_stale_account_permission_is_consumed_and_late_response_rejected(self):
        from unittest.mock import PropertyMock
        strategy = XEMMPerpTieredScanner.__new__(XEMMPerpTieredScanner)
        strategy.config = XEMMPerpTieredScannerConfig(leverage=1)
        strategy.connectors = {"maker": self.connector("bybit"), "taker": self.connector("binance")}
        strategy._entry_account_checks = {}
        for connector in strategy.connectors.values():
            connector._user_stream_tracker.data_source.connection_id = object()
            connector.entry_account_clear = AsyncMock(return_value=True)
            connector._leverage_confirmations = {PAIR: (connector.private_connection_id, 1)}
            self.enterContext(patch.object(type(connector), "ready", new_callable=PropertyMock, return_value=True))
        self.assertFalse(strategy._pair_leverage_ready(PAIR))
        await strategy._entry_account_checks[PAIR][2]
        strategy.connectors["taker"].entry_account_clear.return_value = False
        task = strategy._entry_account_checks[PAIR][2]
        task.confirmed_at = time.monotonic() - 14
        self.assertFalse(strategy._pair_leverage_ready(PAIR))
        await strategy._entry_account_checks[PAIR][2]
        self.assertFalse(strategy._pair_leverage_ready(PAIR))
        for connector in strategy.connectors.values():
            self.assertEqual(2, connector.entry_account_clear.await_count)

    async def test_aggregate_does_not_count_one_unhedged_notional_as_loss(self):
        from hummingbot.strategy_v2.executors.executor_orchestrator import ExecutorOrchestrator
        _, executor, _ = self.entry_executor()
        executor._maker_filled_base, executor._maker_filled_quote = D("1"), D("100")
        executor._maker_fees_quote = D("0.02")
        info = executor.executor_info
        ExecutorOrchestrator._refresh_quote_valuation(info)
        self.assertEqual(D("0"), info.net_pnl_quote)
        self.assertEqual(D("0.02"), info.cum_fees_quote)
        self.assertTrue(info.pnl_available)

    async def test_position_hold_valuation_is_owned_by_position_before_and_after_caching(self):
        from hummingbot.core.rate_oracle.rate_oracle import RateOracle
        from hummingbot.strategy_v2.executors.executor_orchestrator import ExecutorOrchestrator
        from hummingbot.strategy_v2.models.executor_actions import StoreExecutorAction
        from hummingbot.strategy_v2.models.base import RunnableStatus
        from hummingbot.strategy_v2.models.executors import CloseType

        maker_pair = "TEST-USDC"
        _, executor, connectors = self.entry_executor(maker_pair=maker_pair)
        executor._status = RunnableStatus.TERMINATED
        executor.close_type = CloseType.POSITION_HOLD
        executor._maker_filled_base = executor._taker_filled_base = D("1")
        executor._maker_filled_quote = D("100")
        executor._taker_filled_quote = D("101")
        executor._maker_fees_quote = D("0.03")
        executor._taker_fees_quote = D("0.0407")
        orchestrator = ExecutorOrchestrator.__new__(ExecutorOrchestrator)
        orchestrator.strategy = SimpleNamespace(
            connectors=connectors, markets={"maker": {maker_pair}, "taker": {PAIR}},
            market_data_provider=SimpleNamespace(
                get_price_by_type=lambda *args: D("100")))
        orchestrator.cached_performance = {}
        orchestrator.active_executors = {"main": [executor]}
        orchestrator.positions_held = {}
        orchestrator.executors_ids_position_held = []
        oracle = Mock()
        with patch.object(RateOracle, "get_instance", return_value=oracle):
            oracle.get_fresh_pair_rate.return_value = D("0.98")
            before = orchestrator.get_all_reports()["main"]["performance"]
            self.assertEqual([D("1"), D("-1")], [p.net_amount_base for p in orchestrator.positions_held["main"]])
            self.assertEqual(D("0.0701"), orchestrator.get_all_reports()["main"]["performance"].cum_fees_quote)
            with patch("hummingbot.strategy_v2.executors.executor_orchestrator.MarketsRecorder.get_instance",
                       return_value=Mock()):
                orchestrator.store_executor(StoreExecutorAction(controller_id="main", executor_id=executor.config.id))
            self.assertFalse(orchestrator.active_executors["main"])
            oracle.get_fresh_pair_rate.return_value = None
            self.assertFalse(orchestrator.get_all_reports()["main"]["performance"].fees_available)
            oracle.get_fresh_pair_rate.return_value = D("0.98")
            after = orchestrator.get_all_reports()["main"]["performance"]
        self.assertEqual(D("0.0701"), before.cum_fees_quote)
        self.assertEqual(before.cum_fees_quote, after.cum_fees_quote)
        self.assertEqual(before.global_pnl_quote, after.global_pnl_quote)
        self.assertEqual(0, after.unvalued_executors)
        self.assertTrue(after.pnl_available)

    async def test_position_hold_restores_both_legs_and_fx_from_sqlite(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from sqlalchemy import create_engine
        from sqlalchemy.orm import sessionmaker
        from hummingbot.connector.markets_recorder import MarketsRecorder
        from hummingbot.core.data_type.common import PositionMode
        from hummingbot.core.rate_oracle.rate_oracle import RateOracle
        from hummingbot.model.executors import Executors
        from hummingbot.model.position import Position
        from hummingbot.strategy_v2.executors.executor_orchestrator import ExecutorOrchestrator
        from hummingbot.strategy_v2.models.base import RunnableStatus
        from hummingbot.strategy_v2.models.executor_actions import StoreExecutorAction
        from hummingbot.strategy_v2.models.executors import CloseType

        oracle = Mock()
        for standalone in (False, True):
            for legacy in (False, True):
                with (
                    self.subTest(standalone=standalone, legacy=legacy),
                    TemporaryDirectory() as temp,
                    ExitStack() as stack,
                ):
                    engine = create_engine(f"sqlite:///{Path(temp).as_posix()}/positions.sqlite")
                    stack.callback(engine.dispose)
                    for model in (Executors, Position):
                        model.__table__.create(engine)
                    sessions = sessionmaker(bind=engine)
                    recorder = MarketsRecorder.__new__(MarketsRecorder)
                    recorder._sql_manager = SimpleNamespace(get_new_session=sessions)
                    stack.enter_context(patch.object(MarketsRecorder, "get_instance", return_value=recorder))
                    stack.enter_context(patch.object(RateOracle, "get_instance", return_value=oracle))
                    oracle.get_fresh_pair_rate.return_value = D("0.98")

                    maker_pair = "TEST-USDC"
                    strategy, executor, _ = self.entry_executor(maker_pair=maker_pair)
                    strategy.config.position_mode = PositionMode.ONEWAY
                    strategy.controllers = {} if standalone else {"main": object()}
                    strategy.markets = {"maker": {maker_pair}, "taker": {PAIR}}
                    strategy.market_data_provider = SimpleNamespace(get_price_by_type=lambda *args: D("100"))
                    executor.config.controller_id = "main"
                    executor._status = RunnableStatus.TERMINATED
                    executor.close_type = CloseType.POSITION_HOLD
                    executor._maker_filled_base = executor._taker_filled_base = D("1")
                    executor._maker_filled_quote, executor._taker_filled_quote = D("100"), D("101")
                    executor._maker_fees_quote, executor._taker_fees_quote = D("0.03"), D("0.0407")

                    orchestrator = ExecutorOrchestrator(strategy)
                    orchestrator.active_executors["main"] = [executor]
                    before = orchestrator.get_all_reports()["main"]["performance"]
                    orchestrator.store_executor(StoreExecutorAction(executor_id=executor.config.id))
                    orchestrator.store_all_positions()
                    saved = recorder.get_all_positions()
                    self.assertEqual(2, len(saved))
                    self.assertEqual({"NET"}, {row.xemm_bucket for row in saved})
                    if legacy:
                        with sessions() as session, session.begin():
                            session.query(Position).update({Position.xemm_bucket: None})

                    restored = ExecutorOrchestrator(strategy)
                    positions = restored.positions_held["main"]
                    self.assertCountEqual([D("1"), D("-1")], [position.net_amount_base for position in positions])
                    self.assertTrue(all(position.value_in_usdt and position.side is None for position in positions))
                    self.assertEqual(before.cum_fees_quote, D("0.0701"))
                    self.assertEqual(before.volume_traded, D("199"))
                    for rate in (D("0.98"), None, D("0.98")):
                        oracle.get_fresh_pair_rate.return_value = rate
                        for _ in range(2):
                            report = restored.get_all_reports()["main"]["performance"]
                            self.assertEqual(report.pnl_available, rate is not None)
                            self.assertEqual(report.fees_available, rate is not None)
                            self.assertEqual(report.volume_available, rate is not None)
                            if rate is not None:
                                self.assertEqual(before.cum_fees_quote, report.cum_fees_quote)
                                self.assertEqual(before.volume_traded, report.volume_traded)
                                self.assertEqual(before.global_pnl_quote, report.global_pnl_quote)
                            else:
                                self.assertEqual(D("101"), report.volume_traded)

                    # Writing a flipped net bucket replaces its restored row.
                    maker = next(position for position in positions if position.connector_name == "maker")
                    maker._process_order(is_buy=False, amount_base=D("2"), amount_quote=D("202"))
                    restored.store_all_positions()
                    saved_again = recorder.get_all_positions()
                    self.assertEqual({row.id for row in saved}, {row.id for row in saved_again})
                    self.assertEqual(2, len(saved_again))
                    self.assertEqual({"NET"}, {row.xemm_bucket for row in saved_again})
                    row = next(row for row in saved_again if row.connector_name == "maker")
                    self.assertEqual(("SELL", D("1")), (row.side, row.realized_pnl_quote))

    async def test_ordinary_same_market_keeps_valuation_on_restore(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from sqlalchemy import create_engine
        from sqlalchemy.orm import sessionmaker
        from hummingbot.connector.markets_recorder import MarketsRecorder
        from hummingbot.core.data_type.common import PositionMode
        from hummingbot.core.rate_oracle.rate_oracle import RateOracle
        from hummingbot.model.executors import Executors
        from hummingbot.model.position import Position
        from hummingbot.strategy_v2.executors.executor_orchestrator import ExecutorOrchestrator
        from hummingbot.strategy_v2.executors.position_executor.data_types import PositionExecutorConfig
        from hummingbot.strategy_v2.models.base import RunnableStatus
        from hummingbot.strategy_v2.models.executor_actions import StoreExecutorAction
        from hummingbot.strategy_v2.models.executors import CloseType
        from hummingbot.strategy_v2.models.executors_info import ExecutorInfo

        oracle = Mock()
        for db_state in ("standard", "null_ordinary", "all_null_legacy"):
            with (
                self.subTest(db_state=db_state),
                TemporaryDirectory() as temp,
                ExitStack() as stack,
            ):
                engine = create_engine(f"sqlite:///{Path(temp).as_posix()}/mixed.sqlite")
                stack.callback(engine.dispose)
                for model in (Executors, Position):
                    model.__table__.create(engine)
                sessions = sessionmaker(bind=engine)
                recorder = MarketsRecorder.__new__(MarketsRecorder)
                recorder._sql_manager = SimpleNamespace(get_new_session=sessions)
                stack.enter_context(patch.object(MarketsRecorder, "get_instance", return_value=recorder))
                stack.enter_context(patch.object(RateOracle, "get_instance", return_value=oracle))
                oracle.get_fresh_pair_rate.return_value = D("0.98")

                maker_pair = "TEST-USDC"
                strategy, executor, _ = self.entry_executor(maker_pair=maker_pair)
                strategy.config.position_mode = PositionMode.ONEWAY
                strategy.controllers = {"main": object()}
                strategy.markets = {"maker": {maker_pair}, "taker": {PAIR}}
                strategy.market_data_provider = SimpleNamespace(get_price_by_type=lambda *args: D("100"))
                executor.config.controller_id = "main"
                executor._status = RunnableStatus.TERMINATED
                executor.close_type = CloseType.POSITION_HOLD
                executor._maker_filled_base = executor._taker_filled_base = D("1")
                executor._maker_filled_quote, executor._taker_filled_quote = D("100"), D("101")
                executor._maker_fees_quote, executor._taker_fees_quote = D("0.03"), D("0.0407")

                ord_config = PositionExecutorConfig(
                    id="ord-pos-exec",
                    timestamp=100,
                    trading_pair=maker_pair,
                    connector_name="maker",
                    side=TradeType.BUY,
                    amount=D("1"),
                    entry_price=D("100"),
                    controller_id="main",
                )
                ord_info = ExecutorInfo(
                    id=ord_config.id,
                    timestamp=100,
                    type="position_executor",
                    status=RunnableStatus.TERMINATED,
                    config=ord_config,
                    net_pnl_pct=D("0"),
                    net_pnl_quote=D("0"),
                    cum_fees_quote=D("0.1"),
                    filled_amount_quote=D("100"),
                    is_active=False,
                    is_trading=False,
                    close_timestamp=101,
                    close_type=CloseType.POSITION_HOLD,
                    controller_id="main",
                    custom_info={
                        "held_position_orders": [{
                            "client_order_id": "ord-order-1",
                            "trade_type": "BUY",
                            "executed_amount_base": "1",
                            "executed_amount_quote": "100",
                            "cumulative_fee_paid_quote": "0.1",
                        }],
                    },
                )
                ord_executor = SimpleNamespace(config=ord_config, executor_info=ord_info, is_active=False)

                orchestrator = ExecutorOrchestrator(strategy)
                orchestrator.active_executors["main"] = [executor, ord_executor]

                before = orchestrator.get_all_reports()["main"]["performance"]
                self.assertEqual(D("0.1701"), before.cum_fees_quote)
                self.assertEqual(D("299"), before.volume_traded)
                orchestrator.store_executor(StoreExecutorAction(controller_id="main", executor_id=executor.config.id))
                orchestrator.store_executor(StoreExecutorAction(controller_id="main", executor_id=ord_config.id))
                orchestrator.store_all_positions()

                saved = recorder.get_all_positions()
                self.assertEqual(3, len(saved))
                self.assertEqual(1, sum(1 for row in saved if row.xemm_bucket == "STANDARD"))
                self.assertEqual(2, sum(1 for row in saved if row.xemm_bucket == "NET"))
                if db_state == "null_ordinary":
                    with sessions() as session, session.begin():
                        session.query(Position).filter(Position.xemm_bucket == "STANDARD").update(
                            {Position.xemm_bucket: None}
                        )
                elif db_state == "all_null_legacy":
                    with sessions() as session, session.begin():
                        session.query(Position).update({Position.xemm_bucket: None})

                restored = ExecutorOrchestrator(strategy)
                positions = restored.positions_held["main"]
                self.assertEqual(3, len(positions))
                ord_restored = [p for p in positions if not p.value_in_usdt]
                xemm_restored = [p for p in positions if p.value_in_usdt]
                self.assertEqual(1, len(ord_restored))
                self.assertEqual(2, len(xemm_restored))
                self.assertTrue(all(p.side is None for p in xemm_restored))
                self.assertTrue(all(p.db_id is not None for p in positions))
                self.assertFalse(any(p.valuation_uncertain for p in positions))

                for rate in (D("0.98"), None, D("0.98")):
                    oracle.get_fresh_pair_rate.return_value = rate
                    report = restored.get_all_reports()["main"]["performance"]
                    self.assertEqual(report.pnl_available, rate is not None)
                    self.assertEqual(report.fees_available, rate is not None)
                    self.assertEqual(report.volume_available, rate is not None)
                    if rate is not None:
                        self.assertEqual(D("0.1701"), report.cum_fees_quote)
                        self.assertEqual(D("299"), report.volume_traded)

    async def test_legacy_oneway_two_rows_consolidate_to_one_net_position(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from sqlalchemy import create_engine
        from sqlalchemy.orm import sessionmaker
        from hummingbot.connector.markets_recorder import MarketsRecorder
        from hummingbot.core.data_type.common import PositionMode
        from hummingbot.core.rate_oracle.rate_oracle import RateOracle
        from hummingbot.model.executors import Executors
        from hummingbot.model.position import Position
        from hummingbot.strategy_v2.executors.executor_orchestrator import ExecutorOrchestrator
        from hummingbot.strategy_v2.models.base import RunnableStatus
        from hummingbot.strategy_v2.models.executors import CloseType

        def make_leg_executor(side: TradeType, base: Decimal, quote: Decimal, fee: Decimal, ts: float):
            strategy, executor, _ = self.entry_executor(maker_pair=PAIR)
            other_market = executor.config.selling_market.model_copy(
                update={"connector_name": "taker", "trading_pair": PAIR}
            )
            maker_market = executor.config.buying_market.model_copy(
                update={"connector_name": "maker", "trading_pair": PAIR}
            )
            if side == TradeType.BUY:
                buying, selling = maker_market, other_market
            else:
                buying, selling = other_market, maker_market
            executor.config = executor.config.model_copy(
                update={
                    "id": f"ex-{side.name}-{int(ts)}",
                    "controller_id": "main",
                    "timestamp": ts,
                    "maker_side": side,
                    "buying_market": buying,
                    "selling_market": selling,
                }
            )
            executor.maker_connector = "maker"
            executor.maker_trading_pair = PAIR
            executor.taker_connector = "taker"
            executor.taker_trading_pair = PAIR
            executor._status = RunnableStatus.TERMINATED
            executor.close_type = CloseType.POSITION_HOLD
            executor._close_timestamp = ts + 1
            executor._maker_filled_base = base
            executor._maker_filled_quote = quote
            executor._maker_fees_quote = fee
            executor._taker_filled_base = D("0")
            executor._taker_filled_quote = D("0")
            executor._taker_fees_quote = D("0")
            return strategy, executor

        def insert_legacy_row(sessions, row_id: str, side: str, amount: Decimal, price: Decimal,
                              vol: Decimal, realized: Decimal, fee: Decimal, ts: int):
            with sessions() as session, session.begin():
                session.add(Position(
                    id=row_id,
                    controller_id="main",
                    connector_name="maker",
                    trading_pair=PAIR,
                    side=side,
                    xemm_bucket=None,
                    timestamp=ts,
                    volume_traded_quote=vol,
                    amount=amount,
                    breakeven_price=price,
                    unrealized_pnl_quote=D("0"),
                    realized_pnl_quote=realized,
                    cum_fees_quote=fee,
                ))

        for case in ("cumulative", "disjoint", "missing", "hedge"):
            with self.subTest(case=case), TemporaryDirectory() as temp, ExitStack() as stack:
                engine = create_engine(f"sqlite:///{Path(temp).as_posix()}/legacy.sqlite")
                stack.callback(engine.dispose)
                for model in (Executors, Position):
                    model.__table__.create(engine)
                sessions = sessionmaker(bind=engine)
                recorder = MarketsRecorder.__new__(MarketsRecorder)
                recorder._sql_manager = SimpleNamespace(get_new_session=sessions)
                stack.enter_context(patch.object(MarketsRecorder, "get_instance", return_value=recorder))
                oracle = Mock()
                oracle.get_fresh_pair_rate.return_value = D("1")
                stack.enter_context(patch.object(RateOracle, "get_instance", return_value=oracle))

                strategy, ex1 = make_leg_executor(TradeType.BUY, D("1"), D("100"), D("0.03"), 100)
                strategy.config.position_mode = PositionMode.HEDGE if case == "hedge" else PositionMode.ONEWAY
                strategy.controllers = {}
                strategy.markets = {"maker": {PAIR}, "taker": {PAIR}}
                strategy.market_data_provider = SimpleNamespace(get_price_by_type=lambda *args: D("100"))

                if case == "cumulative":
                    _, ex2 = make_leg_executor(TradeType.SELL, D("2"), D("200"), D("0.06"), 200)
                    recorder.store_or_update_executor(ex1)
                    recorder.store_or_update_executor(ex2)
                    insert_legacy_row(sessions, "old-buy", "BUY", D("1"), D("100"), D("100"), D("0"), D("0.03"), 1000)
                    insert_legacy_row(sessions, "new-sell", "SELL", D("1"), D("100"), D("300"), D("0"), D("0.09"), 2000)
                elif case == "disjoint":
                    _, ex2 = make_leg_executor(TradeType.SELL, D("1"), D("102"), D("0.0306"), 200)
                    recorder.store_or_update_executor(ex1)
                    recorder.store_or_update_executor(ex2)
                    insert_legacy_row(sessions, "old-buy", "BUY", D("1"), D("100"), D("100"), D("0"), D("0.03"), 1000)
                    insert_legacy_row(sessions, "new-sell", "SELL", D("1"), D("102"), D("102"), D("0"), D("0.0306"), 2000)
                elif case == "missing":
                    _, ex2 = make_leg_executor(TradeType.SELL, D("1"), D("99"), D("0.02"), 200)
                    recorder.store_or_update_executor(ex2)
                    insert_legacy_row(sessions, "old-buy", "BUY", D("1"), D("100"), D("100"), D("0"), D("0.03"), 1000)
                    insert_legacy_row(sessions, "new-sell", "SELL", D("1"), D("100"), D("300"), D("0"), D("0.09"), 2000)
                else:  # hedge
                    _, ex2 = make_leg_executor(TradeType.SELL, D("1"), D("102"), D("0.0306"), 200)
                    recorder.store_or_update_executor(ex1)
                    recorder.store_or_update_executor(ex2)
                    insert_legacy_row(sessions, "old-buy", "BUY", D("1"), D("100"), D("100"), D("0"), D("0.03"), 1000)
                    insert_legacy_row(sessions, "new-sell", "SELL", D("1"), D("102"), D("102"), D("0"), D("0.0306"), 2000)

                restored = ExecutorOrchestrator(strategy)
                positions = restored.positions_held["main"]
                report = restored.get_all_reports()["main"]["performance"]

                if case == "cumulative":
                    self.assertEqual(1, len(positions))
                    self.assertFalse(positions[0].valuation_uncertain)
                    self.assertEqual(D("-1"), positions[0].net_amount_base)
                    self.assertEqual(D("300"), report.volume_traded)
                    self.assertEqual(D("0.09"), report.cum_fees_quote)
                    self.assertTrue(report.pnl_available and report.fees_available and report.volume_available)
                    restored.store_all_positions()
                    saved = recorder.get_all_positions()
                    self.assertEqual(1, len(saved))
                    self.assertEqual(("new-sell", "NET", "SELL", D("300"), D("0.09")),
                                     (saved[0].id, saved[0].xemm_bucket, saved[0].side,
                                      saved[0].volume_traded_quote, saved[0].cum_fees_quote))
                    # Follow-up fill updates the single NET row.
                    reloaded = ExecutorOrchestrator(strategy)
                    reloaded.positions_held["main"][0].add_orders([{
                        "client_order_id": "followup",
                        "trade_type": "BUY",
                        "executed_amount_base": D("1"),
                        "executed_amount_quote": D("98"),
                        "cumulative_fee_paid_quote": D("0.0294"),
                    }], TradeType.BUY)
                    reloaded.store_all_positions()
                    final_saved = recorder.get_all_positions()
                    self.assertEqual(1, len(final_saved))
                    self.assertEqual(("NET", D("0"), D("2"), D("398"), D("0.1194")),
                                     (final_saved[0].xemm_bucket, final_saved[0].amount,
                                      final_saved[0].realized_pnl_quote,
                                      final_saved[0].volume_traded_quote, final_saved[0].cum_fees_quote))
                elif case == "disjoint":
                    self.assertEqual(1, len(positions))
                    self.assertFalse(positions[0].valuation_uncertain)
                    self.assertEqual(D("0"), positions[0].net_amount_base)
                    self.assertEqual(D("2"), report.realized_pnl_quote)
                    self.assertEqual(D("202"), report.volume_traded)
                    self.assertEqual(D("0.0606"), report.cum_fees_quote)
                    self.assertTrue(report.pnl_available and report.fees_available and report.volume_available)
                    restored.store_all_positions()
                    saved = recorder.get_all_positions()
                    self.assertEqual(1, len(saved))
                    self.assertEqual(("new-sell", "NET", D("202"), D("0.0606")),
                                     (saved[0].id, saved[0].xemm_bucket,
                                      saved[0].volume_traded_quote, saved[0].cum_fees_quote))
                elif case == "missing":
                    self.assertEqual(1, len(positions))
                    self.assertTrue(positions[0].valuation_uncertain)
                    self.assertFalse(report.pnl_available)
                    self.assertFalse(report.fees_available)
                    self.assertFalse(report.volume_available)
                    self.assertEqual(1, report.unvalued_executors)
                    self.assertEqual(D("0"), report.volume_traded)
                    self.assertEqual(D("0"), report.cum_fees_quote)
                    restored.store_all_positions()
                    saved = recorder.get_all_positions()
                    self.assertEqual(1, len(saved))
                    self.assertEqual(("new-sell", "NET"), (saved[0].id, saved[0].xemm_bucket))
                else:  # hedge
                    self.assertEqual(2, len(positions))
                    self.assertTrue(all(p.value_in_usdt and not p.valuation_uncertain for p in positions))
                    restored.store_all_positions()
                    saved = recorder.get_all_positions()
                    self.assertEqual(2, len(saved))
                    self.assertEqual({"BUY", "SELL"}, {row.xemm_bucket for row in saved})

    async def test_aggregate_marks_missing_fx_then_revalues_once(self):
        from hummingbot.core.rate_oracle.rate_oracle import RateOracle
        from hummingbot.strategy_v2.executors.executor_orchestrator import ExecutorOrchestrator
        from hummingbot.strategy_v2.models.executors_info import ExecutorInfo
        from hummingbot.strategy_v2.models.executors import CloseType
        strategy, executor, _ = self.entry_executor()
        buying = executor.config.buying_market.model_copy(update={
            "connector_name": "lighter_perpetual", "trading_pair": "TEST-USDC"})
        executor.config = executor.config.model_copy(update={"buying_market": buying})
        executor.maker_connector = "lighter_perpetual"
        executor.maker_trading_pair = "TEST-USDC"
        executor._maker_filled_base = executor._taker_filled_base = D("1")
        executor._maker_filled_quote, executor._taker_filled_quote = D("100"), D("101")
        executor._maker_fees_quote, executor._taker_fees_quote = D("0.02"), D("0.0505")
        oracle = RateOracle()
        with patch.object(RateOracle, "get_instance", return_value=oracle):
            info = executor.executor_info
            self.assertFalse(info.pnl_available)
            self.assertFalse(info.fees_available)
            info = ExecutorInfo.model_validate_json(info.model_dump_json())
            info.close_type = CloseType.COMPLETED
            orchestrator = ExecutorOrchestrator.__new__(ExecutorOrchestrator)
            orchestrator.cached_performance, orchestrator.active_executors, orchestrator.positions_held = {}, {}, {}
            orchestrator._update_cached_performance("main", info)
            self.assertFalse(orchestrator.generate_performance_report("main").pnl_available)
            oracle.set_price("USDC-USDT", D("0.98"))
            for _ in range(2):
                report = orchestrator.generate_performance_report("main")
                self.assertTrue(report.pnl_available)
                self.assertEqual(D("2.9299"), report.realized_pnl_quote)
                self.assertEqual(D("0.0701"), report.cum_fees_quote)

    def test_settlement_retains_pending_cycle_when_database_commit_fails(self):
        import json
        import tempfile
        from pathlib import Path
        from sqlalchemy import create_engine, event
        from sqlalchemy.orm import sessionmaker
        from hummingbot.connector.markets_recorder import MarketsRecorder
        from hummingbot.model.market_state import MarketState

        with tempfile.TemporaryDirectory() as temporary, ExitStack() as cleanup:
            engine = create_engine("sqlite:///" + str(Path(temporary) / "ledger.sqlite"))
            cleanup.callback(engine.dispose)
            MarketState.__table__.create(engine)
            sessions = sessionmaker(bind=engine)
            recorder = MarketsRecorder.__new__(MarketsRecorder)
            recorder._sql_manager = SimpleNamespace(get_new_session=sessions)
            recorder._config_file_path = "xemm.yml"
            hm = HedgeManager(XEMMPerpTieredScannerConfig(), {}, Mock(), Mock(), Mock())
            hm._accounting_recorder = recorder
            hm.settling["cycle"] = dict(
                eid="cycle", pair=PAIR, amount=D("1"), created=0, accounting_only=True,
                maker_cn="maker", taker_cn="taker", maker_side=TradeType.BUY,
                maker_entry=D("100"), taker_entry=D("101"), entry_fee_quote=D("0"))
            hm.close_fills["cycle"] = {
                "maker": dict(base=D("1"), notional=D("102"), fee=D("0")),
                "taker": dict(base=D("1"), notional=D("100"), fee=D("0"))}
            hm._quote_rates = lambda info: (D("0.98"), D("1"))
            hm.persist_accounting()
            with patch.object(recorder, "save_market_states", side_effect=OSError("write failed")):
                with self.assertRaises(OSError):
                    hm._try_settle(99)
            self.assertIn("cycle", hm.settling)
            self.assertEqual(0, hm.realized_hedge_count)
            failure = [True]
            def fail_first_commit(session):
                if failure[0]:
                    failure[0] = False
                    raise OSError("database is locked")
            event.listen(sessions.class_, "before_commit", fail_first_commit)
            with self.assertRaises(OSError):
                hm._try_settle(100)
            self.assertEqual(0, hm.realized_hedge_count)
            self.assertEqual(D("0"), hm.realized_pnl_quote_total)
            self.assertIn("cycle", hm.settling)
            self.assertIn("cycle", hm.close_fills)
            self.assertNotIn("cycle", hm.closed_executor_ids)
            hm._try_settle(101)
            hm._try_settle(102)
            self.assertEqual(1, hm.realized_hedge_count)
            self.assertEqual(D("2.96"), hm.realized_pnl_quote_total)
            with sessions() as session:
                stored = json.loads(session.query(MarketState).one().saved_state["payload"])
            self.assertEqual(1, stored["count"])
            self.assertEqual(D("2.96"), D(stored["realized"]["decimal"]))
            self.assertFalse(stored["pending"])

    async def test_stop_persists_unknown_close_fee_and_recovers_after_restart(self):
        import tempfile
        from pathlib import Path
        from sqlalchemy import create_engine
        from sqlalchemy.orm import sessionmaker
        from hummingbot.connector.markets_recorder import MarketsRecorder
        from hummingbot.core.data_type.trade_fee import TokenAmount
        from hummingbot.core.rate_oracle.rate_oracle import RateOracle
        from hummingbot.model.market_state import MarketState

        with tempfile.TemporaryDirectory() as temporary, ExitStack() as cleanup:
            engine = create_engine("sqlite:///" + str(Path(temporary) / "ledger.sqlite"))
            cleanup.callback(engine.dispose)
            MarketState.__table__.create(engine)
            sessions = sessionmaker(bind=engine)
            recorder = MarketsRecorder.__new__(MarketsRecorder)
            recorder._sql_manager = SimpleNamespace(get_new_session=sessions)
            recorder._config_file_path = "xemm.yml"
            strategy, _, _ = self.entry_executor()
            hm = strategy._hedge_manager
            hm._accounting_recorder = recorder
            hm.completed_hedges["cycle"] = dict(
                eid="cycle", pair=PAIR, amount=D("1"), created=0, maker_cn="maker", taker_cn="taker",
                maker_side=TradeType.BUY, maker_entry=D("100"), taker_entry=D("101"))
            for leg in ("maker", "taker"):
                hm._register_close_order(leg, "cycle", leg, False, D("1"), D("100"), 0)
                hm.record_close_fill(leg, D("100"), D("1"), exchange_trade_id=leg, flush=False,
                                     fee_quote=D("0") if leg == "maker" else None,
                                     trade_fee=AddedToCostTradeFee(flat_fees=[TokenAmount("BNB", D("0.001"))]))
                hm.record_close_complete(leg, 1)
            self.assertFalse(hm.has_unrecoverable_close_fees)
            await hm.save_accounting_on_stop()
            with sessions() as session:
                state = session.query(MarketState).one().saved_state
            restored = HedgeManager(hm.config, hm.connectors, Mock(), Mock(), Mock())
            restored._accounting_recorder = recorder
            restored._quote_rates = Mock(return_value=(D("1"), D("1")))
            restored.restore_tracking_states(state)
            oracle = Mock()
            with patch.object(RateOracle, "get_instance", return_value=oracle):
                oracle.get_pair_rate.return_value = None
                restored._try_settle(2)
                self.assertIn("cycle", restored.settling)
                oracle.get_pair_rate.reset_mock()
                oracle.get_pair_rate.return_value = D("500")
                restored._try_settle(3)
                restored._try_settle(4)
                oracle.get_pair_rate.assert_called_once_with("BNB-USDT")
            self.assertEqual(1, restored.realized_hedge_count)
            self.assertEqual(D("0.5"), restored.realized_pnl_quote_total)

    async def test_background_ledger_failure_does_not_delay_other_closes(self):
        import threading

        for stop in (False, True):
            with self.subTest(stopping=stop):
                strategy, _, connectors = self.entry_executor()
                hm = strategy._hedge_manager
                hm._accounting_recorder = Mock()
                hm._quote_rates = Mock(return_value=(D("1"), D("1")))
                hm._reference_price = Mock(return_value=D("100"))
                hm._get_pos_size = Mock(return_value=D("1"))
                hm.settling["first"] = dict(
                    eid="first", pair=PAIR, amount=D("1"), created=0, accounting_only=True,
                    maker_cn="maker", taker_cn="taker", maker_side=TradeType.BUY,
                    maker_entry=D("100"), taker_entry=D("101"))
                hm.close_fills["first"] = {
                    leg: dict(base=D("1"), notional=D("100"), fee=D("0")) for leg in ("maker", "taker")}
                hm.completed_hedges["second"] = {**hm.settling["first"], "eid": "second",
                                                 "taker_amount": D("0"), "accounting_only": False}
                maker = connectors["maker"]
                maker.quantize_order_amount = Mock(side_effect=lambda pair, amount: amount)
                maker.sell = Mock(return_value="second-close")
                release = threading.Event()

                def fail_while_busy(state):
                    release.wait(timeout=3)
                    raise OSError("database is locked")

                hm.persist_accounting = Mock(side_effect=fail_while_busy)
                try:
                    if stop:
                        hm.force_close_all(1)
                    else:
                        hm.close_hedges_by_executable_pnl([], 1)
                    self.assertIn("second-close", hm.close_order_index)
                    self.assertFalse(hm._accounting_write[0].done())
                    self.assertEqual(0, hm.realized_hedge_count)
                    self.assertTrue(hm.accounting_blocks_entry)
                finally:
                    release.set()
                with self.assertRaises(OSError):
                    await hm._accounting_write[0]
                hm._finish_accounting_write()
                self.assertIn("first", hm.settling)
                hm.persist_accounting.side_effect = None
                hm._try_settle(2, background=True)
                await hm._accounting_write[0]
                hm._try_settle(3, background=True)
                self.assertEqual(1, hm.realized_hedge_count)
                self.assertNotIn("first", hm.settling)
                if hm._accounting_write is not None:
                    await hm._accounting_write[0]
                    hm._finish_accounting_write()

    def native_account_gate(self, tick_size=2, connectors=None):
        from unittest.mock import PropertyMock
        from hummingbot.core.clock import Clock, ClockMode

        strategy = XEMMPerpTieredScanner.__new__(XEMMPerpTieredScanner)
        strategy.config = XEMMPerpTieredScannerConfig(
            maker_connector="maker", taker_connector="taker", leverage=1)
        strategy.connectors = connectors or {"maker": self.connector("bybit"), "taker": self.connector("binance")}
        strategy._entry_account_checks = {}
        strategy._set_current_timestamp(1)
        self.enterContext(patch.object(type(strategy), "clock", new_callable=PropertyMock,
                                      return_value=Clock(ClockMode.BACKTEST, tick_size=tick_size)))
        for connector in strategy.connectors.values():
            connector._user_stream_tracker.data_source.connection_id = object()
            connector.entry_account_clear = AsyncMock(return_value=True)
            connector._set_trading_pair_leverage = AsyncMock(return_value=(True, ""))
            connector._leverage_confirmations = {PAIR: (connector.private_connection_id, 1)}
            self.enterContext(patch.object(type(connector), "ready", new_callable=PropertyMock, return_value=True))
        return strategy

    async def test_native_long_tick_requires_a_new_snapshot_before_every_maker_open(self):
        from hummingbot.strategy_v2.models.base import RunnableStatus

        for tick_size in (2, 60):
            with self.subTest(tick_size=tick_size):
                owner, executor, connectors = self.entry_executor()
                scanner = self.native_account_gate(tick_size, connectors)
                self.assertFalse(scanner._pair_leverage_ready(PAIR, ("BUY",)))
                await scanner._entry_account_checks[PAIR][2]
                scanner._entry_account_checks[PAIR][2].confirmed_at = time.monotonic() - (tick_size - 0.2)
                self.assertTrue(scanner._pair_leverage_ready(PAIR, ("BUY",)))
                self.assertFalse(scanner._entry_account_checks)

                owner.config = scanner.config
                owner._is_stop_triggered = False
                owner._check_entry_accounts = MethodType(XEMMPerpTieredScanner._check_entry_accounts, owner)
                owner._spread_engine = SimpleNamespace(
                    books_fresh=lambda pair: True, fee_rates=lambda *args: (D("0.001"), D("0.001")))
                executor._status = RunnableStatus.RUNNING
                executor.config.order_amount = D("1")
                executor._maker_filled_base = executor._taker_filled_base = D("0.4")
                executor._maker_filled_quote = executor._taker_filled_quote = D("40")
                executor._maker_target_price = D("100")
                executor.update_prices_and_tx_costs = AsyncMock()
                executor._maker_child_amount = Mock(return_value=D("0.01"))
                executor.place_order = Mock(return_value="fresh-maker")
                connectors["maker"].entry_account_clear.side_effect = [False, True, False]
                for expected_orders in (0, 1, 1):
                    await executor.create_maker_order()
                    self.assertEqual(expected_orders, executor.place_order.call_count)
                    if expected_orders and "fresh-maker" not in connectors["maker"]._order_tracker.all_orders:
                        order = InFlightOrder(
                            client_order_id="fresh-maker", trading_pair=PAIR, order_type=OrderType.LIMIT_MAKER,
                            trade_type=TradeType.BUY, amount=D("0.01"), price=D("100"), creation_timestamp=1)
                        connectors["maker"]._order_tracker.start_tracking_order(order)
                        await connectors["maker"]._order_tracker.process_order_update(OrderUpdate(
                            client_order_id=order.client_order_id, trading_pair=PAIR,
                            update_timestamp=2, new_state=OrderState.CANCELED))
                for name, expected_amount in (("maker", D("0.4")), ("taker", D("-0.4"))):
                    snapshot = connectors[name].entry_account_clear
                    self.assertEqual(4, snapshot.await_count)  # Preflight plus three actual OPEN attempts.
                    self.assertEqual(expected_amount, snapshot.await_args.kwargs["expected_amount"])
                self.assertEqual(PositionAction.OPEN, executor.place_order.call_args.kwargs["position_action"])

    async def test_native_maker_open_rechecks_state_after_price_refresh(self):
        from unittest.mock import PropertyMock
        from hummingbot.strategy_v2.models.base import RunnableStatus

        for reason in ("session", "ready", "status", "stop"):
            with self.subTest(reason=reason):
                owner, executor, connectors = self.entry_executor()
                scanner = self.native_account_gate(connectors=connectors)
                owner.config = scanner.config
                owner._is_stop_triggered = False
                owner._check_entry_accounts = MethodType(XEMMPerpTieredScanner._check_entry_accounts, owner)
                owner._spread_engine = SimpleNamespace(
                    books_fresh=lambda pair: True, fee_rates=lambda *args: (D("0.001"), D("0.001")))
                executor._status = RunnableStatus.RUNNING
                executor._maker_target_price = D("100")
                executor._maker_child_amount = Mock(return_value=D("0.01"))
                executor.place_order = Mock()

                async def refresh_prices():
                    if reason == "session":
                        connectors["taker"]._user_stream_tracker.data_source.connection_id = object()
                    elif reason == "ready":
                        self.enterContext(patch.object(
                            type(connectors["maker"]), "ready", new_callable=PropertyMock, return_value=False))
                    elif reason == "status":
                        executor._status = RunnableStatus.SHUTTING_DOWN
                    else:
                        owner._is_stop_triggered = True

                executor.update_prices_and_tx_costs = AsyncMock(side_effect=refresh_prices)
                await executor.create_maker_order()
                executor.place_order.assert_not_called()
                executor.update_prices_and_tx_costs.assert_awaited_once()
                for connector in connectors.values():
                    connector.entry_account_clear.assert_awaited_once()

    async def test_native_late_account_reply_cannot_restore_invalidated_candidate(self):
        for reason in ("candidate", "session", "disconnect", "ready"):
            with self.subTest(reason=reason):
                strategy = self.native_account_gate()
                connector = strategy.connectors["maker"]
                entered, release = asyncio.Event(), asyncio.Event()

                async def delayed_snapshot(*args, **kwargs):
                    entered.set()
                    try:
                        await release.wait()
                    except asyncio.CancelledError:
                        await release.wait()  # Simulate an RPC completing despite local cancellation.
                    return True

                connector.entry_account_clear = AsyncMock(side_effect=delayed_snapshot)
                self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
                old_task = strategy._entry_account_checks[PAIR][2]
                await entered.wait()
                try:
                    connector.entry_account_clear = AsyncMock(return_value=False)
                    attempt = ("SELL",) if reason == "candidate" else ("BUY",)
                    if reason in ("session", "disconnect"):
                        connector._user_stream_tracker.data_source.connection_id = (
                            None if reason == "disconnect" else object())
                    if reason == "ready":
                        from unittest.mock import PropertyMock
                        ready = self.enterContext(patch.object(
                            type(connector), "ready", new_callable=PropertyMock, return_value=False))
                    self.assertFalse(strategy._pair_leverage_ready(PAIR, attempt))
                    if reason in ("disconnect", "ready"):
                        self.assertFalse(strategy._entry_account_checks)
                        connector._user_stream_tracker.data_source.connection_id = object()
                        if reason == "ready":
                            ready.return_value = True
                        self.assertFalse(strategy._pair_leverage_ready(PAIR, attempt))
                    new_task = strategy._entry_account_checks[PAIR][2]
                    self.assertIsNot(old_task, new_task)
                    await new_task
                finally:
                    release.set()
                    await asyncio.gather(old_task, return_exceptions=True)
                self.assertIs(new_task, strategy._entry_account_checks[PAIR][2])
                self.assertFalse(strategy._pair_leverage_ready(PAIR, attempt))
                self.assertFalse(strategy._entry_account_checks)

    async def test_native_rotation_and_early_skip_discard_pending_and_completed_checks(self):
        for completed in (False, True):
            for reason in ("inactive", "switching", "stale", "blocked", "halted", "disabled", "public_data"):
                with self.subTest(completed=completed, reason=reason):
                    strategy = self.native_account_gate()
                    strategy._hedge_manager = HedgeManager(
                        strategy.config, strategy.connectors, Mock(), Mock(), Mock())
                    strategy._risk_manager = SimpleNamespace(trading_halted=reason == "halted",
                                                             position_modes_ready=lambda: True)
                    strategy.config.entries_enabled = reason != "disabled"
                    strategy._pilot_started_at = None
                    strategy._last_scan_ts = 1
                    strategy._active_pairs = set() if reason == "inactive" else {PAIR}
                    strategy._switching_pairs = {PAIR} if reason == "switching" else set()
                    strategy._pair_force_close_sent = set()
                    strategy._pair_quality_block_until = {}
                    strategy._entry_reservations = {}
                    strategy._spread_engine = SimpleNamespace(
                        imbalance_cap=lambda: D("1000"),
                        calculate_spread=lambda pair: (D("0.01"), D("0"), D("0"), D("100")),
                        min_eligible_raw_spread=lambda pair: D("0.001"),
                        books_fresh=lambda pair: reason != "stale")
                    strategy.get_all_executors = Mock(return_value=[])
                    strategy._log_unavailable_account_fees = Mock()
                    strategy._cancel_stale_idle_executors = Mock(return_value=[])
                    strategy._stop_idle_executors = Mock(return_value=[])
                    strategy._pair_occupied = Mock(return_value=False)
                    strategy._log_entry_block = Mock()
                    strategy._hedge_manager.blocks_pair = Mock(return_value=reason == "blocked")
                    self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
                    task = strategy._entry_account_checks[PAIR][2]
                    if completed:
                        await task
                    if reason == "public_data":
                        strategy._is_stop_triggered = False
                        strategy._tick_counter = 0
                        strategy.update_executors_info = Mock()
                        strategy._schedule_close_reconciliation = Mock()
                        strategy.market_data_provider = SimpleNamespace(ready=False)
                        strategy.on_tick()
                    else:
                        self.assertFalse(strategy.determine_executor_actions())
                    self.assertFalse(strategy._entry_account_checks)
                    await asyncio.gather(task, return_exceptions=True)

    async def test_stable_account_confirmation_survives_two_second_clock_tick(self):
        from unittest.mock import PropertyMock
        strategy = XEMMPerpTieredScanner.__new__(XEMMPerpTieredScanner)
        strategy.config = XEMMPerpTieredScannerConfig(leverage=1)
        strategy.connectors = {"maker": self.connector("bybit"), "taker": self.connector("binance")}
        strategy._entry_account_checks = {}
        self.enterContext(patch.object(type(strategy), "clock", new_callable=PropertyMock,
                                      return_value=SimpleNamespace(tick_size=2)))
        for connector in strategy.connectors.values():
            connector._user_stream_tracker.data_source.connection_id = object()
            connector.entry_account_clear = AsyncMock(return_value=True)
            connector._leverage_confirmations = {PAIR: (connector.private_connection_id, 1)}
            self.enterContext(patch.object(type(connector), "ready", new_callable=PropertyMock, return_value=True))
        self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
        await strategy._entry_account_checks[PAIR][2]
        strategy._entry_account_checks[PAIR][2].confirmed_at = time.monotonic() - 1.8
        self.assertTrue(strategy._pair_leverage_ready(PAIR, ("BUY",)))
        self.assertFalse(strategy._entry_account_checks)
        self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
        await strategy._entry_account_checks[PAIR][2]

    async def test_account_check_cannot_authorize_a_different_candidate(self):
        from unittest.mock import PropertyMock
        strategy = XEMMPerpTieredScanner.__new__(XEMMPerpTieredScanner)
        strategy.config = XEMMPerpTieredScannerConfig(leverage=1)
        strategy.connectors = {"maker": self.connector("bybit"), "taker": self.connector("binance")}
        strategy._entry_account_checks = {}
        for connector in strategy.connectors.values():
            connector._user_stream_tracker.data_source.connection_id = object()
            connector.entry_account_clear = AsyncMock(return_value=True)
            connector._leverage_confirmations = {PAIR: (connector.private_connection_id, 1)}
            self.enterContext(patch.object(type(connector), "ready", new_callable=PropertyMock, return_value=True))
        first = ("BUY", "maker", "taker", D("0.01"), D("1"))
        second = ("SELL", "taker", "maker", D("0.02"), D("1"))
        self.assertFalse(strategy._pair_leverage_ready(PAIR, first))
        await strategy._entry_account_checks[PAIR][2]
        for connector in strategy.connectors.values():
            connector.entry_account_clear.return_value = False
        self.assertFalse(strategy._pair_leverage_ready(PAIR, second))
        await strategy._entry_account_checks[PAIR][2]
        self.assertFalse(strategy._pair_leverage_ready(PAIR, second))
        for connector in strategy.connectors.values():
            self.assertEqual(2, connector.entry_account_clear.await_count)

    async def test_terminal_event_is_not_replayed_after_cache_expiry_or_json_restore(self):
        for state, tag in ((OrderState.FAILED, MarketEvent.OrderFailure),
                           (OrderState.CANCELED, MarketEvent.OrderCancelled),
                           (OrderState.FILLED, MarketEvent.BuyOrderCompleted)):
            with self.subTest(state=state):
                connector = self.connector("bybit")
                order = InFlightOrder(
                    client_order_id="terminal", exchange_order_id="777", trading_pair=PAIR,
                    order_type=OrderType.LIMIT, trade_type=TradeType.BUY,
                    amount=D("1"), price=D("100"), creation_timestamp=0)
                if state == OrderState.FILLED:
                    order.executed_amount_base, order.executed_amount_quote = D("1"), D("100")
                events = []
                listener = EventForwarder(events.append)
                connector.add_listener(tag, listener)
                update = OrderUpdate(client_order_id=order.client_order_id, exchange_order_id="777",
                                     trading_pair=PAIR, update_timestamp=1, new_state=state)
                connector._order_tracker.start_tracking_order(order)
                await connector._order_tracker.process_order_update(update)
                self.assertEqual(1, len(events))
                for restore in (False, True, False):
                    connector._order_tracker._cached_orders.pop(order.client_order_id, None)
                    if restore:
                        order = InFlightOrder.from_json(order.to_json())
                    connector._order_tracker.start_tracking_order(order)
                    await connector._order_tracker.process_order_update(update)
                    self.assertNotIn(order.client_order_id, connector._order_tracker.active_orders)
                    self.assertEqual(1, len(events))

    async def test_local_close_retries_after_minimum_rule_changes(self):
        from hummingbot.connector.trading_rule import TradingRule
        strategy, _, connectors = self.entry_executor()
        connector = connectors["maker"]
        hm = strategy._hedge_manager
        hm.completed_hedges["e"] = dict(eid="e", pair=PAIR, amount=D("1"), maker_cn="maker",
                                       taker_cn="taker", maker_side=TradeType.BUY, maker_entry=D("100"),
                                       taker_entry=D("101"))
        rule = TradingRule(trading_pair=PAIR, min_order_size=D("0.5"), min_base_amount_increment=D("0.001"))
        connector._trading_rules[PAIR] = rule
        hm._register_close_order("invalid", "e", "maker", False, D("1"), D("100"), 0)
        events = []
        callback = EventForwarder(events.append)
        connector.add_listener(MarketEvent.OrderFailure, callback)
        rule.min_order_size = D("2")
        await connector._create_order(TradeType.SELL, "invalid", PAIR, D("1"),
                                      OrderType.MARKET, D("100"), position_action=PositionAction.CLOSE)
        await asyncio.sleep(0)
        self.assertEqual(1, len(events))
        self.assertEqual("validation", events[0].failure_stage)
        connector.quantize_order_amount = Mock(side_effect=lambda pair, amount: amount)
        connector.sell = Mock(return_value="valid-close")
        hm._reference_price = lambda info, leg: D("100")
        rule.min_order_size = D("0.5")
        hm.record_close_failure("invalid", 1, events[0])
        rule.min_order_size = D("2")
        self.assertIsNone(hm._send_close("e", hm.completed_hedges["e"], "maker", D("1"), 2))
        rule.min_order_size = D("0.5")
        self.assertEqual("valid-close", hm._send_close("e", hm.completed_hedges["e"], "maker", D("1"), 3))
        connector.sell.assert_called_once()

    async def test_codes_in_transport_text_never_confirm_rejection(self):
        from hummingbot.strategy_v2.models.executors import TrackedOrder
        for code in ("330005", "110007", "-2019", "-2027", "-5022"):
            strategy, executor, connectors = self.entry_executor()
            connector = connectors["taker"]
            oid = "123" + code + "000"
            native = InFlightOrder(
                client_order_id=oid, trading_pair=PAIR, order_type=OrderType.MARKET,
                trade_type=TradeType.SELL, amount=D("1"), price=D("100"), creation_timestamp=0)
            connector._order_tracker.start_tracking_order(native)
            executor._hedge_orders[oid] = TrackedOrder(order_id=oid)
            executor._hedge_requested[oid] = D("1")
            executor.place_taker_order = Mock()
            executor.register_events()
            try:
                await connector._order_tracker.process_order_update(OrderUpdate(
                    client_order_id=oid, trading_pair=PAIR, update_timestamp=1, new_state=OrderState.FAILED,
                    misc_updates={"error_type": "OSError", "error_message": f"Error submitting {oid}: timeout"}))
                await asyncio.sleep(0)
                self.assertIn(oid, executor._uncertain_order_ids)
                executor.place_taker_order.assert_not_called()
            finally:
                executor.unregister_events()

    async def test_bybit_limit_maker_rejection_survives_runtime_adapter(self):
        from hummingbot.connector.trading_rule import TradingRule
        from hummingbot.core.data_type.common import PositionMode
        from hummingbot.strategy_v2.models.executors import CloseType, TrackedOrder
        from scripts.xemm_perp_v4.bybit_adapter import install_bybit_runtime_fixes

        for code, close_type in ((110007, CloseType.INSUFFICIENT_BALANCE),
                                 (330005, CloseType.FAILED), (110003, None), (None, None)):
            with self.subTest(code=code):
                _, executor, connectors = self.entry_executor()
                connector = connectors["maker"]
                self.assertTrue(install_bybit_runtime_fixes(connector))
                connector._perpetual_trading.set_position_mode(PositionMode.ONEWAY)
                connector._trading_rules[PAIR] = TradingRule(
                    PAIR, min_order_size=D("0.001"), min_price_increment=D("0.01"),
                    min_base_amount_increment=D("0.001"))
                if code is None:
                    connector._api_post = AsyncMock(side_effect=IOError("timeout while creating 110007"))
                else:
                    connector._api_post = AsyncMock(return_value={"retCode": code, "retMsg": "Rejected", "result": {}})
                oid = "maker-open"
                executor._maker_orders[oid] = executor.maker_order = TrackedOrder(order_id=oid)
                failures = []
                listener = EventForwarder(failures.append)
                connector.add_listener(MarketEvent.OrderFailure, listener)
                executor.register_events()
                try:
                    await connector._create_order(
                        TradeType.BUY, oid, PAIR, D("1"), OrderType.LIMIT_MAKER, D("100"),
                        position_action=PositionAction.OPEN)
                    await asyncio.sleep(0)
                    await asyncio.sleep(0)

                    self.assertEqual(1, connector._api_post.await_count)
                    request = connector._api_post.await_args.kwargs["data"]
                    self.assertEqual("Limit", request["orderType"])
                    self.assertEqual("PostOnly", request["timeInForce"])
                    self.assertEqual(1, len(failures))
                    event = failures[0]
                    if code is None:
                        self.assertIsNone(event.failure_stage)
                        self.assertIn(oid, executor._uncertain_order_ids)
                        self.assertFalse(executor.is_confirmed_zero_fill_rejection(oid))
                    else:
                        self.assertEqual(("rejected", connector.name, str(code)),
                                         (event.failure_stage, event.exchange, event.error_code))
                        self.assertNotIn(oid, executor._uncertain_order_ids)
                        self.assertTrue(executor.is_confirmed_zero_fill_rejection(oid))
                    self.assertEqual(close_type, executor.close_type)
                finally:
                    executor.unregister_events()
                    connector.remove_listener(MarketEvent.OrderFailure, listener)

    async def test_binance_postonly_rejection_uses_http_payload_and_event_metadata(self):
        from hummingbot.core.data_type.common import PositionMode
        from hummingbot.strategy_v2.models.executors import TrackedOrder

        strategy, executor, connectors = self.entry_executor()
        connector = connectors["taker"]
        connector._perpetual_trading.set_position_mode(PositionMode.ONEWAY)
        error = IOError("HTTP create request rejected")
        error.http_status, error.error_payload = 400, {"code": -5022, "msg": "PostOnly rejected"}
        connector._api_post = AsyncMock(side_effect=error)
        with self.assertRaises(IOError):
            await connector._place_order(
                "postonly", PAIR, D("1"), TradeType.SELL, OrderType.LIMIT_MAKER, D("100"), PositionAction.OPEN)
        self.assertEqual("-5022", error.order_failure["error_code"])
        self.assertEqual("rejected", error.order_failure["failure_stage"])
        executor.maker_connector, executor.taker_connector = "taker", "maker"
        order = InFlightOrder(client_order_id="postonly", trading_pair=PAIR, order_type=OrderType.LIMIT_MAKER,
                              trade_type=TradeType.SELL, amount=D("1"), price=D("100"), creation_timestamp=0)
        connector._order_tracker.start_tracking_order(order)
        executor._maker_orders["postonly"] = TrackedOrder(order_id="postonly")
        executor.maker_order = executor._maker_orders["postonly"]
        executor.register_events()
        try:
            connector._update_order_after_failure("postonly", PAIR, error)
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            self.assertTrue(executor.is_confirmed_zero_fill_rejection("postonly"))
            self.assertIsNone(executor.maker_order)
            self.assertFalse(executor._uncertain_order_ids)
        finally:
            executor.unregister_events()

    async def test_local_close_validation_and_expired_failed_recovery(self):
        from hummingbot.core.event.events import MarketOrderFailureEvent
        strategy, _, connectors = self.entry_executor()
        connector = connectors["maker"]
        hm = strategy._hedge_manager
        hm.completed_hedges["e"] = dict(
            eid="e", pair=PAIR, amount=D("1"), maker_cn="maker", taker_cn="taker", maker_side=TradeType.BUY)
        oid = "close-failed"
        native = InFlightOrder(
            client_order_id=oid, trading_pair=PAIR, order_type=OrderType.MARKET, trade_type=TradeType.SELL,
            amount=D("1"), price=D("100"), creation_timestamp=0)
        connector._order_tracker.start_tracking_order(native)
        hm._register_close_order(oid, "e", "maker", False, D("1"), D("100"), 0)
        await connector._order_tracker.process_order_update(OrderUpdate(
            client_order_id=oid, trading_pair=PAIR, update_timestamp=1, new_state=OrderState.FAILED))
        hm.record_close_failure(oid, 1, event=MarketOrderFailureEvent(
            timestamp=1, order_id=oid, order_type=OrderType.MARKET, failure_stage="validation"))
        self.assertEqual(0, hm._order_reserved(oid, hm.close_order_index[oid]))
        self.assertEqual((D("1"), D("100"), False), hm.completed_hedges["e"]["invalid_closes"]["maker"][:3])
        connector._order_tracker._cached_orders.pop(oid)
        connector._request_order_status = AsyncMock(return_value=OrderUpdate(
            client_order_id=oid, exchange_order_id="777", trading_pair=PAIR, update_timestamp=2,
            new_state=OrderState.FAILED, misc_updates={"executed_amount_base": "0"}))
        connector._all_trade_updates_for_order = AsyncMock(return_value=[])
        for _ in range(2):
            self.assertTrue(await strategy._reconcile_native_order("maker", native))
            self.assertNotIn(oid, connector._order_tracker.active_orders)
            self.assertTrue(hm.close_order_index[oid]["terminal"])

    async def test_leverage_without_user_stream_and_maker_open_after_disconnect(self):
        strategy, executor, connectors = self.entry_executor()
        connector = connectors["maker"]
        connector._user_stream_tracker = None
        connector._set_trading_pair_leverage = AsyncMock(return_value=(True, ""))
        await connector._execute_set_leverage(PAIR, 5)
        connector._set_trading_pair_leverage.assert_awaited_once_with(PAIR, 5)
        self.assertIsNone(connector.private_connection_id)
        self.assertFalse(connector.is_leverage_confirmed(PAIR, 5))
        strategy._is_stop_triggered = False
        strategy._check_entry_accounts = MethodType(XEMMPerpTieredScanner._check_entry_accounts, strategy)
        executor.place_order = Mock()
        await executor.create_maker_order()
        executor.place_order.assert_not_called()

    async def test_cached_failed_close_reserves_only_unconfirmed_quantity(self):
        connector = self.connector("bybit")
        hm = HedgeManager(XEMMPerpTieredScannerConfig(), {"bybit": connector}, Mock(), Mock(), Mock())
        hm.completed_hedges["e1"] = dict(eid="e1", pair=PAIR, amount=D("1"), maker_cn="bybit",
                                         taker_cn="bybit", maker_side=TradeType.BUY)
        oid = "cached-close"
        order = InFlightOrder(
            client_order_id=oid, trading_pair=PAIR, order_type=OrderType.MARKET, trade_type=TradeType.SELL,
            amount=D("1"), price=D("100"), creation_timestamp=0, position=PositionAction.CLOSE)
        connector._order_tracker.start_tracking_order(order)
        hm._register_close_order(oid, "e1", "maker", False, D("1"), D("100"), 0)
        await connector._order_tracker.process_order_update(OrderUpdate(
            client_order_id=oid, trading_pair=PAIR, update_timestamp=1, new_state=OrderState.FAILED))
        hm.record_close_failure(oid, 1)
        hm._reconcile_close_orders(1)
        idx = hm.close_order_index[oid]
        self.assertEqual(D("1"), hm._order_reserved(oid, idx))
        connector._order_tracker._cached_orders.pop(oid)
        hm.record_close_fill(oid, D("100"), D("0.4"), fee_quote=D("0"), exchange_trade_id="1", flush=False)
        hm._reconcile_close_orders(2)
        self.assertEqual(D("0.6"), hm._order_reserved(oid, idx))
        self.assertFalse(idx["terminal"])

    async def test_entry_account_gate_requires_both_confirmed_legs_after_reconnect(self):
        _, _, connectors = self.entry_executor()
        strategy = XEMMPerpTieredScanner.__new__(XEMMPerpTieredScanner)
        strategy.config = XEMMPerpTieredScannerConfig(leverage=1)
        strategy.connectors = connectors
        strategy._entry_account_checks = {}
        for connector in connectors.values():
            connector._user_stream_tracker.data_source.connection_id = object()
            connector.entry_account_clear = AsyncMock(return_value=True)
            connector._set_trading_pair_leverage = AsyncMock(return_value=(True, ""))
            from unittest.mock import PropertyMock
            self.enterContext(patch.object(type(connector), "ready", new_callable=PropertyMock, return_value=True))
            self.assertEqual(1, connector.get_leverage(PAIR))
            self.assertFalse(connector.is_leverage_confirmed(PAIR, 1))

        async def refresh():
            strategy._entry_account_checks.clear()
            self.assertFalse(strategy._pair_leverage_ready(PAIR))
            await strategy._entry_account_checks[PAIR][2]
            return strategy._pair_leverage_ready(PAIR)

        self.assertFalse(await refresh())  # Applies settings, then requires another snapshot.
        self.assertTrue(await refresh())
        connectors["taker"]._user_stream_tracker.data_source.connection_id = object()
        connectors["taker"].entry_account_clear.return_value = False
        self.assertFalse(await refresh())
        self.assertFalse(connectors["taker"].is_leverage_confirmed(PAIR, 1))
        connectors["taker"].entry_account_clear.side_effect = IOError("REST unavailable")
        self.assertFalse(await refresh())
        connectors["taker"].entry_account_clear.side_effect = None
        connectors["taker"].entry_account_clear.return_value = True
        self.assertFalse(await refresh())
        self.assertTrue(await refresh())

    def test_excluded_pair_uses_no_ws_slot_through_alias_or_ranking(self):
        from hummingbot.core.data_type.common import PositionMode

        for maker, taker in (("lighter_perpetual", "bybit_perpetual"),
                             ("bybit_perpetual", "lighter_perpetual")):
            for auto in (False, True):
                with self.subTest(maker=maker, auto=auto):
                    config = XEMMPerpTieredScannerConfig(
                        maker_connector=maker, taker_connector=taker, position_mode=PositionMode.ONEWAY,
                        margin_mode="CROSS", auto_discover_pairs=auto, scan_pairs="AA-USDC,ZZ-USDC",
                        rest_discovery_pairs="", excluded_pairs="AA-USDT", max_ws_pairs=1)
                    with patch("scripts.xemm_perp_v4.main.discover_pairs_sync",
                               return_value=({"AA-USDT", "ZZ-USDT"}, [("AA-USDT", 0.2), ("ZZ-USDT", 0.1)])):
                        XEMMPerpTieredScanner.init_markets(config)
                    self.assertEqual({"ZZ-USDT"}, config.discovered_pairs)
                    self.assertEqual({"ZZ-USDC"}, XEMMPerpTieredScanner.markets["lighter_perpetual"])
                    self.assertEqual({"ZZ-USDT"}, XEMMPerpTieredScanner.markets["bybit_perpetual"])

    async def test_fx_expiry_tracks_only_the_pair_and_accepts_unchanged_updates(self):
        from hummingbot.core.rate_oracle.rate_oracle import RateOracle

        oracle = RateOracle()
        with patch("hummingbot.core.rate_oracle.rate_oracle.time.monotonic") as now:
            now.return_value = 10
            oracle.set_price("USDC-USDT", D("0.98"))
            now.return_value = 131
            oracle.set_price("OTHER-USDT", D("1"))
            self.assertIsNone(oracle.get_fresh_pair_rate("USDC-USDT", 120))
            for invalid in (D("0"), D("-1"), D("NaN")):
                oracle.set_price("USDC-USDT", invalid)
                self.assertIsNone(oracle.get_fresh_pair_rate("USDC-USDT", 120))
            oracle.set_price("USDC-USDT", D("0.98"))
            self.assertEqual(D("0.98"), oracle.get_fresh_pair_rate("USDC-USDT", 120))
            now.return_value = 200
            oracle.set_price("USDC-USDT", D("0.98"))
            now.return_value = 300
            self.assertEqual(D("0.98"), oracle.get_fresh_pair_rate("USDC-USDT", 120))

    async def test_binance_recovers_identity_before_native_trade_query(self):
        from hummingbot.connector.derivative.binance_perpetual import binance_perpetual_constants as constants
        for initial_id in (None, "UNKNOWN"):
            connector = self.connector("binance")
            order = InFlightOrder(client_order_id="accepted-no-ack", exchange_order_id=initial_id, trading_pair=PAIR,
                                  order_type=OrderType.MARKET, trade_type=TradeType.BUY,
                                  amount=D("0.1"), price=D("100"), creation_timestamp=0, initial_state=OrderState.OPEN)
            connector._order_tracker.start_tracking_order(order)
            calls = []
            async def api_get(path_url, params, is_auth_required, limit_id=None):
                calls.append(path_url)
                if path_url == constants.ORDER_URL:
                    self.assertEqual(params["origClientOrderId"], order.client_order_id)
                    return dict(orderId=501, clientOrderId=order.client_order_id, updateTime=1000, status="FILLED")
                self.assertEqual(params["orderId"], "501")
                return [dict(orderId=501, id=9, positionSide="LONG", commissionAsset="USDT", commission="0.005",
                             time=1000, price="100", qty="0.1", quoteQty="10")]
            connector._api_get = api_get
            strategy = SimpleNamespace(connectors={"binance": connector}, current_timestamp=1,
                                       _terminal_order_events={}, logger=lambda: Mock(),
                                       _hedge_manager=SimpleNamespace(close_order_index={}))
            self.assertTrue(await XEMMPerpTieredScanner._reconcile_native_order(strategy, "binance", order))
            self.assertEqual(calls, [constants.ORDER_URL, constants.ACCOUNT_TRADE_LIST_URL])
            self.assertEqual(order.exchange_order_id, "501")
            self.assertEqual(order.executed_amount_base, D("0.1"))

    async def test_margin_failure_belongs_only_to_its_executor(self):
        from hummingbot.strategy_v2.models.executors import TrackedOrder, CloseType
        strategy, executor, connectors = self.entry_executor()
        other = PerpXEMMExecutor(strategy, executor.config.model_copy(update={
            "id": "other-cycle",
            "buying_market": executor.config.buying_market.model_copy(update={"trading_pair": "OTHER-USDT"}),
            "selling_market": executor.config.selling_market.model_copy(update={"trading_pair": "OTHER-USDT"})}))
        executor._maker_orders["mine"] = TrackedOrder(order_id="mine")
        other._maker_orders["other"] = TrackedOrder(order_id="other")
        native = InFlightOrder(client_order_id="mine", exchange_order_id="x", trading_pair=PAIR,
                               order_type=OrderType.LIMIT_MAKER, trade_type=TradeType.BUY,
                               amount=D("0.1"), price=D("100"), creation_timestamp=0, initial_state=OrderState.OPEN)
        connectors["maker"]._order_tracker.start_tracking_order(native)
        executor.register_events()
        other.register_events()
        try:
            await connectors["maker"]._order_tracker.process_order_update(OrderUpdate(
                trading_pair=PAIR, update_timestamp=1, new_state=OrderState.FAILED, client_order_id="mine",
                misc_updates={"error_message": "110007 not enough", "failure_stage": "rejected",
                              "error_code": "110007", "exchange": connectors["maker"].name}))
            await asyncio.sleep(0)
            self.assertEqual(executor.close_type, CloseType.INSUFFICIENT_BALANCE)
            self.assertIsNone(other.close_type)
            self.assertFalse(other._margin_entry_failed)
            strategy.cancel.assert_not_called()
        finally:
            executor.unregister_events()
            other.unregister_events()

    async def test_child_replacement_respects_remaining_quote_on_each_venue(self):
        from hummingbot.connector.trading_rule import TradingRule
        _, executor, connectors = self.entry_executor()
        for connector in connectors.values():
            connector._trading_rules[PAIR] = TradingRule(
                trading_pair=PAIR, min_order_size=D("0.001"), min_price_increment=D("0.01"),
                min_base_amount_increment=D("0.001"), min_notional_size=D("5"))
            book = OrderBook()
            book.apply_snapshot([OrderBookRow(100, 100, 1)], [OrderBookRow(101, 100, 1)], 1)
            connector.order_book_tracker._order_books[PAIR] = book
        executor._maker_filled_base = D("0.05")
        executor._maker_filled_quote = D("5")
        executor._taker_filled_base = D("0.05")
        executor._taker_filled_quote = D("5")
        executor._maker_target_price = D("100.10")
        executor.get_price = Mock(return_value=D("100.10"))
        # The old 0.10 replacement would bring the cycle to $15.01.
        self.assertEqual(executor._maker_child_amount(), D("0"))  # remaining $10 cannot meet the $10 child minimum
        executor._strategy.config.maker_slice_min_notional_quote = D("5")
        child = executor._maker_child_amount()
        self.assertEqual(child, D("0.099"))
        self.assertLessEqual(executor._maker_filled_quote + child * executor._maker_target_price, D("15"))
        executor._taker_filled_quote = D("6")
        executor._unhedged_base = D("0.01")
        executor._hedge_requested["pending"] = D("0.02")
        executor._hedge_filled_by_order["pending"] = D("0")
        child = executor._maker_child_amount()
        self.assertLessEqual(executor._taker_filled_quote + (child + D("0.03")) * D("100.10"), D("15"))

    async def test_delayed_binance_depth_keeps_exchange_age_with_sequential_ids(self):
        from hummingbot.connector.derivative.binance_perpetual.binance_perpetual_api_order_book_data_source import (
            BinancePerpetualAPIOrderBookDataSource,
        )
        connector = self.connector("binance")
        source = BinancePerpetualAPIOrderBookDataSource([PAIR], connector, connector._web_assistants_factory)
        old_ms = int((time.time() - 10) * 1000)
        source._request_order_book_snapshot = AsyncMock(return_value=dict(
            E=old_ms, lastUpdateId=100, bids=[[100, 10]], asks=[[101, 10]]))
        snapshot = await source._order_book_snapshot(PAIR)
        self.assertEqual(snapshot.timestamp, old_ms * 1e-3)
        queue = asyncio.Queue()
        queue.put_nowait(snapshot)
        for uid in (101, 102):
            await source._parse_order_book_diff_message(dict(data=dict(
                s="TESTUSDT", E=old_ms, U=uid, u=uid, pu=uid-1, b=[[100, 10]], a=[[101, 10]])), queue)
        tracker = OrderBookTracker(source, [PAIR])
        tracker._order_books[PAIR] = OrderBook()
        tracker._tracking_message_queues[PAIR] = queue
        task = asyncio.create_task(tracker._track_single_book(PAIR))
        try:
            await asyncio.sleep(0)
            config = XEMMPerpTieredScannerConfig(maker_connector="maker", taker_connector="taker")
            mdp = SimpleNamespace(connectors={cn: SimpleNamespace(order_book_tracker=tracker) for cn in ("maker", "taker")})
            engine = SpreadEngine(config, mdp, Mock())
            self.assertGreater(engine.book_age("maker", PAIR), 9)
            self.assertFalse(engine.books_fresh(PAIR))
            await source._parse_order_book_diff_message(dict(data=dict(
                s="TESTUSDT", E=int(time.time()*1000), U=103, u=103, pu=102, b=[], a=[])), queue)
            await asyncio.sleep(0)
            self.assertTrue(engine.books_fresh(PAIR))
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_active_entry_risk_drains_children_and_captures_late_fill(self):
        from hummingbot.strategy_v2.models.executors import TrackedOrder
        from hummingbot.strategy_v2.models.base import RunnableStatus
        strategy, executor, connectors = self.entry_executor()
        strategy._is_stop_triggered = False
        executor._status = RunnableStatus.RUNNING
        executor._maker_filled_base = executor._taker_filled_base = D("0.1")
        executor._maker_filled_quote, executor._taker_filled_quote = D("10"), D("10.1")
        executor._maker_fees_quote, executor._taker_fees_quote = D("0.004"), D("0.00505")
        hm = strategy._hedge_manager
        hm.spread_engine = SimpleNamespace(book_age=lambda *args: 0,
                                           fee_rates=lambda *args: (D("0.0004"), D("0.0005")))
        hm._depth_price = lambda info, leg: D("90") if leg == "maker" else D("101")
        info = lambda: SimpleNamespace(id=executor.config.id, config=executor.config, is_done=executor.is_closed,
                                      close_type=executor.close_type, custom_info=executor.get_custom_info())
        for cn, side, orders in (("maker", TradeType.BUY, executor._maker_orders),
                                  ("taker", TradeType.SELL, executor._hedge_orders)):
            order = InFlightOrder(client_order_id="entry-"+cn, exchange_order_id="x-"+cn, trading_pair=PAIR,
                                  trade_type=side, order_type=OrderType.LIMIT_MAKER if cn == "maker" else OrderType.MARKET,
                                  amount=D("0.15"), price=D("100"), creation_timestamp=0, initial_state=OrderState.OPEN)
            connectors[cn]._order_tracker.start_tracking_order(order)
            orders[order.client_order_id] = TrackedOrder(order_id=order.client_order_id)
            orders[order.client_order_id].order = order
            connectors[cn]._all_trade_updates_for_order = AsyncMock(return_value=[])
            connectors[cn]._request_order_status = AsyncMock(return_value=OrderUpdate(
                trading_pair=PAIR, update_timestamp=1, new_state=OrderState.OPEN,
                client_order_id=order.client_order_id, exchange_order_id=order.exchange_order_id))
        executor.register_events()
        executor.place_taker_order = Mock(side_effect=AssertionError("Risk handoff must not OPEN another hedge"))
        try:
            hm.close_hedges_by_executable_pnl([info()], 1)
            self.assertIn(str(executor.config.id), hm.entry_risk_exit_ids)
            executor.request_risk_exit()
            self.assertEqual(strategy.cancel.call_count, 2)
            await executor.control_shutdown_process()
            self.assertFalse(executor.is_closed)
            connectors["maker"]._order_tracker.process_trade_update(TradeUpdate(
                trade_id="late", client_order_id="entry-maker", exchange_order_id="x-maker", trading_pair=PAIR,
                fill_timestamp=2, fill_price=D("100"), fill_base_amount=D("0.01"), fill_quote_amount=D("1"),
                fee=AddedToCostTradeFee(percent=D("0.0004"))))
            executor.place_taker_order.assert_not_called()
            for cn in ("maker", "taker"):
                connectors[cn]._request_order_status.return_value = OrderUpdate(
                    trading_pair=PAIR, update_timestamp=2, new_state=OrderState.CANCELED,
                    client_order_id="entry-"+cn, exchange_order_id="x-"+cn)
            executor._risk_exit_reconcile_ts.clear()
            await executor.control_shutdown_process()
            self.assertTrue(executor.is_closed)
            hm.register_completed_hedges([info()], 3)
            self.assertEqual(hm.completed_hedges[str(executor.config.id)]["maker_amount"], D("0.11"))
            self.assertEqual(hm.completed_hedges[str(executor.config.id)]["force_reason"], "LOSS_BUDGET")
        finally:
            executor.unregister_events()

    async def test_cached_transport_failure_retries_only_confirmed_open_residual(self):
        from hummingbot.strategy_v2.models.executors import TrackedOrder

        for filled in (D("1"), D("0.4")):
            with self.subTest(filled=filled):
                strategy, executor, connectors = self.entry_executor()
                strategy._is_stop_triggered = False
                connector = connectors["taker"]
                connector._update_positions = AsyncMock()
                connector.quantize_order_amount = Mock(side_effect=lambda pair, amount: amount)
                executor.get_price = Mock(return_value=D("100"))
                executor._minimum_hedge_amount = Mock(return_value=D("0.01"))
                executor.place_taker_order = Mock(return_value="replacement")
                oid = "timed-out"
                native = InFlightOrder(
                    client_order_id=oid, trading_pair=PAIR, order_type=OrderType.MARKET,
                    trade_type=TradeType.SELL, amount=D("1"), price=D("100"), creation_timestamp=0)
                connector._order_tracker.start_tracking_order(native)
                executor._hedge_orders[oid] = TrackedOrder(order_id=oid)
                executor._hedge_requested[oid] = D("1")
                executor.register_events()
                try:
                    await connector._order_tracker.process_order_update(OrderUpdate(
                        trading_pair=PAIR, update_timestamp=1, new_state=OrderState.FAILED, client_order_id=oid,
                        misc_updates={"error_type": "TimeoutError", "error_message": "response lost"}))
                    await asyncio.sleep(0)
                    self.assertIn(oid, executor._uncertain_order_ids)
                    executor._flush_partial_hedge(force=True)
                    executor.place_taker_order.assert_not_called()
                    connector._request_order_status = AsyncMock(return_value=OrderUpdate(
                        trading_pair=PAIR, update_timestamp=2, client_order_id=oid, exchange_order_id="777",
                        new_state=OrderState.FILLED if filled == 1 else OrderState.CANCELED,
                        misc_updates={"executed_amount_base": str(filled)}))
                    trade = TradeUpdate(
                        trade_id="fill", client_order_id=oid, exchange_order_id="777", trading_pair=PAIR,
                        fill_timestamp=2, fill_price=D("100"), fill_base_amount=filled,
                        fill_quote_amount=filled * D("100"), fee=AddedToCostTradeFee(percent=D("0")))
                    connector._all_trade_updates_for_order = AsyncMock(return_value=[trade, trade])
                    await executor._reconcile_uncertain_orders()
                    self.assertEqual(executor._taker_filled_base, filled)
                    self.assertNotIn(oid, executor._uncertain_order_ids)
                    if filled == 1:
                        executor.place_taker_order.assert_not_called()
                    else:
                        executor.place_taker_order.assert_called_once_with(D("0.6"), D("100"))
                finally:
                    executor.unregister_events()

    async def test_native_lost_entry_failure_does_not_retry_open_hedge(self):
        from hummingbot.strategy_v2.models.executors import TrackedOrder
        strategy, executor, connectors = self.entry_executor()
        connector = connectors["taker"]
        order = InFlightOrder(client_order_id="hedge-lost", exchange_order_id="x", trading_pair=PAIR,
                              order_type=OrderType.MARKET, trade_type=TradeType.SELL,
                              amount=D("0.1"), price=D("100"), creation_timestamp=0, initial_state=OrderState.OPEN)
        connector._order_tracker.start_tracking_order(order)
        executor._hedge_orders[order.client_order_id] = TrackedOrder(order_id=order.client_order_id)
        executor._hedge_orders[order.client_order_id].order = order
        executor._hedge_requested[order.client_order_id] = D("0.1")
        executor._hedge_filled_by_order[order.client_order_id] = D("0")
        executor.place_taker_order = Mock(side_effect=AssertionError("Unknown hedge is still reserved"))
        executor.register_events()
        try:
            for _ in range(connector._order_tracker.lost_order_count_limit + 1):
                await connector._order_tracker.process_order_not_found(order.client_order_id)
            await asyncio.sleep(0)
            self.assertNotIn(order.client_order_id, executor._completed_order_ids)
            self.assertTrue(executor._risk_exit_requested)
            self.assertFalse(executor._entry_orders_terminal())
            await connector._order_tracker.process_order_not_found(order.client_order_id)
            self.assertNotIn(order.client_order_id, connector._order_tracker.lost_orders)
            self.assertFalse(executor._entry_orders_terminal())
            executor.place_taker_order.assert_not_called()
            self.assertEqual(strategy._hedge_manager.entry_halt_reason, "entry_order_status_uncertain")
        finally:
            executor.unregister_events()

    async def test_shutdown_replays_entry_fills_into_executor_and_realized_cycle(self):
        await self._shutdown_entry_replay_case()

    async def test_normal_tick_recovers_lost_close_and_hedges_partial_without_stop(self):
        await self._normal_close_recovery_case("OPEN")

    async def test_normal_tick_retries_failed_status_without_releasing_reserve(self):
        await self._normal_close_recovery_case("ERROR")

    async def test_normal_tick_does_not_treat_local_failed_fallback_as_exchange_confirmation(self):
        await self._normal_close_recovery_case("LOCAL_FAILED")

    async def test_normal_tick_retries_when_close_object_was_never_saved(self):
        await self._normal_close_recovery_case("NO_OBJECT")

    async def _normal_close_recovery_case(self, first_status):
        from hummingbot.connector.trading_rule import TradingRule
        strategy, _, connectors = self.entry_executor()
        hm = strategy._hedge_manager
        strategy._is_stop_triggered = False
        strategy._tick_counter = 0
        strategy.current_timestamp = 1000
        strategy._close_reconcile_task = None
        strategy._schedule_close_reconciliation = MethodType(XEMMPerpTieredScanner._schedule_close_reconciliation, strategy)
        strategy._reconcile_uncertain_closes = MethodType(XEMMPerpTieredScanner._reconcile_uncertain_closes, strategy)
        strategy._close_order_for_recovery = MethodType(XEMMPerpTieredScanner._close_order_for_recovery, strategy)
        strategy._fill_fee_in_quote = XEMMPerpTieredScanner._fill_fee_in_quote
        strategy.get_all_executors = lambda: []
        strategy.update_executors_info = lambda: None
        strategy.market_data_provider = SimpleNamespace(ready=False, get_price_by_type=lambda *args: D("100"))
        hm.mdp = strategy.market_data_provider
        hm.completed_hedges["cycle"] = dict(
            eid="cycle", pair=PAIR, amount=D("1"), maker_amount=D("1"), taker_amount=D("1"), created=0,
            maker_cn="maker", taker_cn="taker", maker_side=TradeType.BUY,
            maker_entry=D("100"), taker_entry=D("101"), entry_fee_quote=D("0.07"), requeue_count=0)
        for connector in connectors.values():
            connector._trading_rules[PAIR] = TradingRule(
                trading_pair=PAIR, min_order_size=D("0.001"), min_base_amount_increment=D("0.001"),
                min_price_increment=D("0.01"), min_notional_size=D("5"))
            connector.cancel = Mock()
        maker, taker = connectors["maker"], connectors["taker"]
        order = InFlightOrder(client_order_id="lost-close", exchange_order_id="exchange-close", trading_pair=PAIR,
                              order_type=OrderType.LIMIT_MAKER, trade_type=TradeType.SELL,
                              amount=D("1"), price=D("100.2"), creation_timestamp=0,
                              initial_state=OrderState.OPEN, position=PositionAction.CLOSE)
        maker._order_tracker.start_tracking_order(order)
        hm._register_close_order(order.client_order_id, "cycle", "maker", True, D("1"), D("100.2"), 0)
        for _ in range(maker._order_tracker.lost_order_count_limit + 1):
            await maker._order_tracker.process_order_not_found(order.client_order_id)
        hm._reconcile_close_orders(1)
        await maker._order_tracker.process_order_not_found(order.client_order_id)
        self.assertNotIn(order.client_order_id, maker._order_tracker.all_fillable_orders)
        if first_status == "NO_OBJECT":
            hm.close_order_index[order.client_order_id].pop("tracked", None)
            hm.close_order_index[order.client_order_id].pop("status_uncertain", None)
            strategy.current_timestamp = 4
        started, resume = asyncio.Event(), asyncio.Event()
        async def first(tracked_order):
            started.set()
            await resume.wait()
            if first_status in ("ERROR", "NO_OBJECT"):
                raise IOError("Temporary private API failure")
            return OrderUpdate(trading_pair=PAIR, update_timestamp=1,
                               new_state=OrderState.OPEN if first_status == "OPEN" else OrderState.FAILED,
                               client_order_id=order.client_order_id,
                               exchange_order_id=order.exchange_order_id if first_status == "OPEN" else None)
        maker._request_order_status = AsyncMock(side_effect=first)
        maker._all_trade_updates_for_order = AsyncMock(return_value=[])
        sent = []
        def close(pair, amount, price, order_type, position_action):
            self.assertEqual(position_action, PositionAction.CLOSE)
            oid = "hedge-close-" + str(len(sent))
            native = InFlightOrder(client_order_id=oid, exchange_order_id="x-"+oid, trading_pair=pair,
                                   order_type=order_type, trade_type=TradeType.BUY, amount=amount, price=price,
                                   creation_timestamp=1, initial_state=OrderState.OPEN, position=position_action)
            taker._order_tracker.start_tracking_order(native)
            sent.append(amount)
            return oid
        taker.buy = close
        XEMMPerpTieredScanner.on_tick(strategy)
        task = strategy._close_reconcile_task
        try:
            await asyncio.wait_for(started.wait(), 1)
            XEMMPerpTieredScanner.on_tick(strategy)
            self.assertIs(strategy._close_reconcile_task, task)
            self.assertEqual(maker._request_order_status.await_count, 1)
            self.assertEqual(hm._order_reserved(order.client_order_id, hm.close_order_index[order.client_order_id]), D("1"))
            resume.set()
            await task
            self.assertFalse(hm.close_order_index[order.client_order_id]["terminal"])
            self.assertFalse(sent)
            if first_status != "OPEN":
                maker._all_trade_updates_for_order.assert_not_awaited()
            XEMMPerpTieredScanner.on_tick(strategy)
            self.assertEqual(maker._request_order_status.await_count, 1)  # retry interval is enforced
            maker._request_order_status.side_effect = None
            maker._request_order_status.return_value = OrderUpdate(
                trading_pair=PAIR, update_timestamp=2, new_state=OrderState.CANCELED,
                client_order_id=order.client_order_id, exchange_order_id=order.exchange_order_id)
            maker._all_trade_updates_for_order.return_value = [TradeUpdate(
                trade_id="missed-part", client_order_id=order.client_order_id, exchange_order_id=order.exchange_order_id,
                trading_pair=PAIR, fill_timestamp=2, fill_price=D("100.2"), fill_base_amount=D("0.4"),
                fill_quote_amount=D("40.08"), fee=AddedToCostTradeFee(percent=D("0.0004")))]
            hm.close_order_index[order.client_order_id]["next_status_reconcile_ts"] = 0
            XEMMPerpTieredScanner.on_tick(strategy)
            await strategy._close_reconcile_task
            idx = hm.close_order_index[order.client_order_id]
            self.assertTrue(idx["terminal"])
            self.assertTrue(idx["rest_terminal_confirmed"])
            self.assertEqual(hm._order_reserved(order.client_order_id, idx), 0)
            self.assertEqual(hm.close_fills["cycle"]["maker"]["base"], D("0.4"))
            self.assertEqual(sent, [D("0.4")])
            self.assertFalse(hm.completed_hedges["cycle"].get("reconciliation_required", False))
            XEMMPerpTieredScanner.on_tick(strategy)
            self.assertEqual(sent, [D("0.4")])
        finally:
            resume.set()
            if strategy._close_reconcile_task is not None:
                await strategy._close_reconcile_task

    async def test_shutdown_skips_confirmed_zero_fill_rejection_even_after_cache_expiry(self):
        for expired in (False, True):
            with self.subTest(cache_expired=expired):
                await self._shutdown_entry_replay_case("110007 not enough", cache_expired=expired)

    async def test_shutdown_skips_native_local_validation_without_exchange_identity(self):
        await self._shutdown_entry_replay_case(
            "Order amount is lower than minimum order size. The order will not be created.",
            error_type="ValueError", cache_expired=True)

    async def test_shutdown_does_not_skip_transport_failure_without_exchange_identity(self):
        await self._shutdown_entry_replay_case("request timed out", error_type="TimeoutError", expect_flat=False)

    async def test_transport_error_containing_rejection_digits_is_not_confirmed_rejection(self):
        await self._shutdown_entry_replay_case("request 110007 timed out", error_type="TimeoutError", expect_flat=False)

    async def _shutdown_entry_replay_case(self, rejection=None, error_type="OSError", cache_expired=False, expect_flat=True):
        from hummingbot.connector.derivative.position import Position
        from hummingbot.connector.trading_rule import TradingRule
        from hummingbot.core.data_type.common import PositionSide
        from hummingbot.strategy_v2.models.executors import TrackedOrder, CloseType
        from hummingbot.strategy_v2.models.base import RunnableStatus

        strategy, executor, connectors = self.entry_executor()
        hm = strategy._hedge_manager
        strategy._entry_reservations[str(executor.config.id)] = dict(pair=PAIR)
        strategy._position_auditor = SimpleNamespace(snapshot_positions=lambda: {})
        strategy._collect_open_positions = MethodType(XEMMPerpTieredScanner._collect_open_positions, strategy)
        strategy.update_executors_info = lambda: None
        strategy.get_all_executors = lambda: [SimpleNamespace(
            id=executor.config.id, config=executor.config, is_done=executor.is_closed,
            close_type=executor.close_type, custom_info=executor.get_custom_info())]
        executor._status = RunnableStatus.SHUTTING_DOWN
        executor.close_type = CloseType.EARLY_STOP
        executor._maker_target_complete = True
        # Neither entry fill was delivered to the native tracker or executor.
        for cn, side, entry, rate, orders in (
            ("maker", TradeType.BUY, D("100"), D("0.0004"), executor._maker_orders),
            ("taker", TradeType.SELL, D("101"), D("0.0005"), executor._hedge_orders),
        ):
            connector = connectors[cn]
            connector._trading_rules[PAIR] = TradingRule(
                trading_pair=PAIR, min_order_size=D("0.001"), min_base_amount_increment=D("0.001"),
                min_price_increment=D("0.01"), min_notional_size=D("5"))
            oid = "entry-" + cn
            native = InFlightOrder(client_order_id=oid, exchange_order_id="x-"+oid, trading_pair=PAIR,
                                   order_type=OrderType.LIMIT_MAKER if cn == "maker" else OrderType.MARKET,
                                   trade_type=side, amount=D("0.15"), price=entry, creation_timestamp=0,
                                   initial_state=OrderState.OPEN, position=PositionAction.OPEN)
            connector._order_tracker.start_tracking_order(native)
            orders[oid] = TrackedOrder(order_id=oid)
            orders[oid].order = native
            connector.cancel = Mock()
            connector._request_order_status = AsyncMock(return_value=OrderUpdate(
                trading_pair=PAIR, update_timestamp=1, new_state=OrderState.CANCELED,
                client_order_id=oid, exchange_order_id=native.exchange_order_id))
            connector._all_trade_updates_for_order = AsyncMock(return_value=[TradeUpdate(
                trade_id="fill-"+cn, client_order_id=oid, exchange_order_id=native.exchange_order_id,
                trading_pair=PAIR, fill_timestamp=1, fill_price=entry, fill_base_amount=D("0.1"),
                fill_quote_amount=D("0.1")*entry, fee=AddedToCostTradeFee(percent=rate))])
            connector._update_positions = AsyncMock()
            position_side = PositionSide.LONG if cn == "maker" else PositionSide.SHORT
            connector._perpetual_trading.set_position("position", Position(
                trading_pair=PAIR, position_side=position_side, unrealized_pnl=D("0"), entry_price=entry,
                amount=D("0.1") if cn == "maker" else D("-0.1"), leverage=D("5")))
        executor._hedge_requested["entry-taker"] = D("0.15")
        executor._hedge_filled_by_order["entry-taker"] = D("0")
        executor.register_events()
        if rejection is not None:
            rejected = InFlightOrder(client_order_id="rejected-child", trading_pair=PAIR,
                                     order_type=OrderType.LIMIT_MAKER, trade_type=TradeType.BUY,
                                     amount=D("0.05"), price=D("100"), creation_timestamp=0)
            connectors["maker"]._order_tracker.start_tracking_order(rejected)
            executor._maker_orders[rejected.client_order_id] = TrackedOrder(order_id=rejected.client_order_id)
            await connectors["maker"]._order_tracker.process_order_update(OrderUpdate(
                trading_pair=PAIR, update_timestamp=1, new_state=OrderState.FAILED,
                client_order_id=rejected.client_order_id,
                misc_updates=dict(error_message=rejection, error_type=error_type,
                                  failure_stage=("validation" if error_type == "ValueError" else "rejected")
                                  if expect_flat else None, error_code="110007",
                                  exchange=connectors["maker"].name)))
            await asyncio.sleep(0)
            self.assertEqual(executor.is_confirmed_zero_fill_rejection(rejected.client_order_id), expect_flat)
            if cache_expired:
                connectors["maker"]._order_tracker._cached_orders.pop(rejected.client_order_id, None)
                executor._maker_orders[rejected.client_order_id].order = None
                self.assertTrue(executor.is_confirmed_zero_fill_rejection(rejected.client_order_id))
            original_status = connectors["maker"]._request_order_status.return_value
            async def status(tracked_order):
                if tracked_order.client_order_id == rejected.client_order_id:
                    raise IOError("Rejected order was never created on the exchange")
                return original_status
            connectors["maker"]._request_order_status.side_effect = status
        prices = {"maker": D("100.2"), "taker": D("100.8")}
        hm.mdp = SimpleNamespace(get_price_by_type=lambda cn, pair, kind: prices[cn])
        strategy.market_data_provider = hm.mdp
        strategy._fill_fee_in_quote = XEMMPerpTieredScanner._fill_fee_in_quote
        listeners = []
        tasks = []
        for cn, connector in connectors.items():
            for tag, method in ((MarketEvent.OrderFilled, XEMMPerpTieredScanner.did_fill_order),
                                (MarketEvent.OrderCancelled, XEMMPerpTieredScanner.did_cancel_order),
                                (MarketEvent.BuyOrderCompleted, XEMMPerpTieredScanner.did_complete_buy_order),
                                (MarketEvent.SellOrderCompleted, XEMMPerpTieredScanner.did_complete_sell_order)):
                listener = EventForwarder(MethodType(method, strategy))
                connector.add_listener(tag, listener)
                listeners.append((connector, tag, listener))
            def submit(pair, amount, price, order_type, position_action, cn=cn, conn=connector):
                self.assertEqual(position_action, PositionAction.CLOSE)
                oid = "close-" + cn
                native = InFlightOrder(client_order_id=oid, exchange_order_id="x-"+oid, trading_pair=pair,
                                       trade_type=TradeType.SELL if cn == "maker" else TradeType.BUY,
                                       order_type=order_type, amount=amount, price=price, creation_timestamp=1,
                                       initial_state=OrderState.OPEN, position=position_action)
                conn._order_tracker.start_tracking_order(native)
                async def settle():
                    conn._order_tracker.process_trade_update(TradeUpdate(
                        trade_id="fill-"+oid, client_order_id=oid, exchange_order_id=native.exchange_order_id,
                        trading_pair=pair, fill_timestamp=2, fill_price=prices[cn], fill_base_amount=amount,
                        fill_quote_amount=amount*prices[cn], fee=AddedToCostTradeFee(percent=D("0.0005"))))
                    conn._perpetual_trading.remove_position("position")
                    await conn._order_tracker.process_order_update(OrderUpdate(
                        trading_pair=pair, update_timestamp=2, new_state=OrderState.FILLED, client_order_id=oid))
                tasks.append(asyncio.create_task(settle()))
                return oid
            connector.sell = submit
            connector.buy = submit
        try:
            await XEMMPerpTieredScanner._flatten_all_positions(strategy)
            await asyncio.gather(*tasks)
            if not expect_flat:
                self.assertTrue(strategy._collect_open_positions())
                self.assertEqual(hm.realized_hedge_count, 0)
                self.assertFalse(tasks)
                return
            if rejection is not None:
                self.assertTrue(all(call.kwargs["tracked_order"].client_order_id != "rejected-child"
                                    for call in connectors["maker"]._request_order_status.await_args_list))
            self.assertEqual(executor._maker_filled_base, D("0.1"))
            self.assertEqual(executor._taker_filled_base, D("0.1"))
            self.assertEqual(executor.get_cum_fees_quote(), D("0.00905"))
            self.assertEqual(hm.realized_hedge_count, 1)
            self.assertEqual(hm.realized_pnl_quote_total, D("0.02090"))
            self.assertFalse(strategy._collect_open_positions())
        finally:
            executor.unregister_events()
            for connector, tag, listener in listeners:
                connector.remove_listener(tag, listener)

    async def test_bitget_fees_and_strict_spread_age(self):
        bitget = self.connector("bitget")
        binance = self.connector("binance")
        response = {"code": "00000", "data": {"makerFeeRate": "0", "takerFeeRate": "0.0006"}}
        with patch.object(bitget, "_api_get", new=AsyncMock(return_value=response)):
            await bitget._update_account_fees()
        binance.account_fee_rates(PAIR)
        binance._account_fee_cache[PAIR] = (D("0.0002"), D("0.0005"), time.monotonic())
        engine = SpreadEngine.__new__(SpreadEngine)
        engine.config = SimpleNamespace(require_account_fees=True, max_fee_age_sec=900,
                                        maker_connector="bitget", taker_connector="binance",
                                        slippage_buffer_pct=D("0"))
        engine.mdp = SimpleNamespace(connectors={"bitget": bitget, "binance": binance})
        self.assertTrue(engine.cost_pct(PAIR).is_finite())
        maker, taker, stamp = bitget._account_fee_cache[PAIR]
        stamp = int(stamp)
        bitget._account_fee_cache[PAIR] = (maker, taker, stamp)
        for age in (300, 301, 900):
            with patch("hummingbot.connector.derivative.bitget_perpetual.bitget_perpetual_derivative.time.monotonic",
                       return_value=stamp + age):
                self.assertIsNotNone(engine.fee_rates("bitget", PAIR))
                fee = bitget._get_fee("TEST", "USDT", OrderType.MARKET, TradeType.BUY,
                                      PositionAction.OPEN, D("1"))
                self.assertEqual(fee.percent, engine.fee_rates("bitget", PAIR)[1])
        with patch("hummingbot.connector.derivative.bitget_perpetual.bitget_perpetual_derivative.time.monotonic",
                   return_value=stamp + 901):
            self.assertIsNone(engine.fee_rates("bitget", PAIR))
            self.assertEqual(engine.cost_pct(PAIR), D("Infinity"))
        self.assertEqual((maker, taker), (D("0"), D("0.0006")))

    async def test_bitget_public_refresh_does_not_block_new_account_demand(self):
        connector = self.connector("bitget")
        connector._set_trading_pair_symbol_map(bidict({"TESTUSDT": PAIR, "ETHUSDT": "ETH-USDT"}))
        public_started, public_stopped, initial, dynamic = (asyncio.Event() for _ in range(4))

        async def public_refresh():
            public_started.set()
            try:
                await asyncio.Future()
            finally:
                public_stopped.set()

        async def response(**kwargs):
            (dynamic if kwargs["params"]["symbol"] == "ETHUSDT" else initial).set()
            return {"code": "00000", "data": {"makerFeeRate": "0", "takerFeeRate": "0.0006"}}

        async def wake(_):
            await asyncio.sleep(0)

        with patch.object(connector, "_update_trading_fees", new=public_refresh), \
                patch.object(connector, "_api_get", new=AsyncMock(side_effect=response)) as request, \
                patch.object(connector, "_sleep", new=wake):
            task = asyncio.create_task(connector._trading_fees_polling_loop())
            try:
                await asyncio.wait_for(public_started.wait(), 2)
                await asyncio.wait_for(initial.wait(), 2)
                self.assertIsNone(connector.account_fee_rates("ETH-USDT"))
                await asyncio.wait_for(dynamic.wait(), 2)
                self.assertIsNotNone(connector.account_fee_rates("ETH-USDT"))
                self.assertEqual(request.await_count, 2)
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            self.assertTrue(public_stopped.is_set())

    async def test_missing_fees_are_logged_before_inactive_pair_filter(self):
        config = XEMMPerpTieredScannerConfig(maker_connector="bitget", taker_connector="binance",
                                             max_completed_cycles=0, pilot_duration_sec=0)
        connectors = {"bitget": self.connector("bitget"), "binance": self.connector("binance")}
        logger = Mock()
        engine = SpreadEngine(config, SimpleNamespace(connectors=connectors), logger)
        engine.ws_universe = [PAIR]
        engine.spread_ranking = [(PAIR, D("0.005"), D("0.005"), D("0"), "WS")]
        strategy = SimpleNamespace(
            config=config, connectors=connectors, current_timestamp=1000, _last_scan_ts=0,
            _hedge_manager=SimpleNamespace(entry_halt_reason=None, quarantined_pairs={}, pair_reentry_after={}),
            _risk_manager=SimpleNamespace(trading_halted=False), _rest_scanner=SimpleNamespace(rest_ticker_cache={}),
            _spread_engine=engine, _failed_setup_pairs={}, _active_pairs=set(), _switching_pairs=set(),
            _pair_activated_ts={}, _entry_block_log={}, logger=lambda: logger)
        strategy._log_entry_block = MethodType(XEMMPerpTieredScanner._log_entry_block, strategy)
        strategy._log_unavailable_account_fees = MethodType(
            XEMMPerpTieredScanner._log_unavailable_account_fees, strategy)

        with patch.object(engine, "scan_and_rank_pairs"), patch.object(engine, "get_top_pairs", wraps=engine.get_top_pairs) as select:
            original = select._mock_wraps

            def stop_after_filter(*args, **kwargs):
                self.assertEqual(original(*args, **kwargs), ([], [], []))
                self.assertTrue(logger.info.called)
                raise RuntimeError("selection checked")

            select.side_effect = stop_after_filter
            for _ in range(2):
                strategy._last_scan_ts = 0
                with self.assertRaisesRegex(RuntimeError, "selection checked"):
                    XEMMPerpTieredScanner.determine_executor_actions(strategy)
        self.assertEqual(logger.info.call_count, 1)
        self.assertIn("ACCOUNT_FEES_UNAVAILABLE", logger.info.call_args.args[0])

    async def test_bybit_account_fees_use_authenticated_native_http(self):
        connector = self.connector("bybit")
        transport = AsyncMock(return_value=SimpleNamespace(status=200, json=AsyncMock(return_value={
            "retCode": 0, "result": {"list": [
                {"symbol": "TESTUSDT", "makerFeeRate": "0.0004", "takerFeeRate": "0.00055"}]}})))
        with patch.object(RESTConnection, "call", new=transport):
            await connector._update_trading_fees()
        self.assertEqual(connector.account_fee_rates(PAIR)[:2], (D("0.0004"), D("0.00055")))
        request = transport.await_args.args[0]
        self.assertEqual(request.url, "https://api.bybit.com/v5/account/fee-rate")
        self.assertEqual(request.headers["X-BAPI-API-KEY"], "test")
        self.assertEqual(request.params["symbol"], "TESTUSDT")
        self.assertIn("X-BAPI-SIGN", request.headers)
        await connector._update_trading_fees()
        self.assertEqual(transport.await_count, 1)

    async def test_binance_account_fees_and_native_fee_signature(self):
        connector = self.connector("binance")
        transport = AsyncMock(return_value=SimpleNamespace(status=200, json=AsyncMock(return_value={
            "symbol": "TESTUSDT", "makerCommissionRate": "-0.0001", "takerCommissionRate": "0.0005"})))
        with patch.object(RESTConnection, "call", new=transport):
            await connector._update_trading_fees()
        self.assertEqual(connector.account_fee_rates(PAIR)[:2], (D("-0.0001"), D("0.0005")))
        request = transport.await_args.args[0]
        self.assertEqual(request.url, "https://fapi.binance.com/fapi/v1/commissionRate")
        self.assertEqual(request.headers["X-MBX-APIKEY"], "test")
        self.assertIn("signature", request.params)
        fee = connector.get_fee(base_currency="TEST", quote_currency="USDT", order_type=OrderType.LIMIT_MAKER,
                                order_side=TradeType.BUY, position_action=PositionAction.OPEN,
                                amount=D("1"), price=D("100"), is_maker=True)
        self.assertEqual(fee.fee_amount_in_token(trading_pair=PAIR, price=D("100"), order_amount=D("1"),
                                               token="USDT"), D("-0.01"))

    async def test_invalid_fee_reply_keeps_timestamp_and_uses_bounded_retry(self):
        for venue in ("bybit", "binance"):
            connector = self.connector(venue)
            connector.account_fee_rates(PAIR)
            old = (D("0.0004"), D("0.0005"), time.monotonic() - 1000)
            connector._account_fee_cache[PAIR] = old
            if venue == "bybit":
                payload = {"retCode": 10001, "retMsg": "error"}
            else:
                payload = {"symbol": "TESTUSDT", "makerCommissionRate": "NaN", "takerCommissionRate": "0.0005"}
            connector._api_get = AsyncMock(return_value=payload)
            await connector._update_trading_fees()
            self.assertEqual(connector._account_fee_cache[PAIR], old)
            await connector._update_trading_fees()
            self.assertEqual(connector._api_get.await_count, 1)

    async def test_real_tracker_cancel_event_survives_cache_removal(self):
        connector = self.connector("bybit")
        seen = []
        listener = EventForwarder(lambda event: seen.append(event.order_id))
        self.assertIsInstance(listener, EventListener)
        connector.add_listener(MarketEvent.OrderCancelled, listener)
        order = InFlightOrder(client_order_id="close-1", exchange_order_id="exchange-1", trading_pair=PAIR,
                              order_type=OrderType.LIMIT_MAKER, trade_type=TradeType.SELL,
                              amount=D("1"), price=D("100"), creation_timestamp=0,
                              initial_state=OrderState.OPEN)
        connector._order_tracker.start_tracking_order(order)
        await connector._order_tracker.process_order_update(OrderUpdate(
            trading_pair=PAIR, update_timestamp=1, new_state=OrderState.CANCELED, client_order_id="close-1"))
        self.assertEqual(seen, ["close-1"])
        self.assertNotIn("close-1", connector.in_flight_orders)
        self.assertTrue(connector._order_tracker.all_fillable_orders["close-1"].is_done)
        manager = HedgeManager(XEMMPerpTieredScannerConfig(), {"bybit": connector}, Mock(), Mock(), Mock())
        idx = {"cn": "bybit"}
        self.assertIs(manager._tracked_order(idx, "close-1"), order)
        connector._order_tracker._cached_orders.clear()
        self.assertNotIn("close-1", connector._order_tracker.all_fillable_orders)
        self.assertIs(manager._tracked_order(idx, "close-1"), order)

    async def test_native_book_freshness_changes_only_after_application(self):
        tracker = OrderBookTracker(data_source=Mock(), trading_pairs=[PAIR])
        tracker._order_books[PAIR] = OrderBook()
        tracker._tracking_message_queues[PAIR] = asyncio.Queue()
        metrics = tracker.metrics.get_or_create_pair_metrics(PAIR)
        metrics.last_diff_timestamp = time.perf_counter()
        self.assertEqual(metrics.last_applied_timestamp, 0)
        message = OrderBookMessage(OrderBookMessageType.SNAPSHOT,
                                   {"trading_pair": PAIR, "update_id": 1,
                                    "bids": [[100, 10]], "asks": [[101, 10]]}, timestamp=1)
        tracker._tracking_message_queues[PAIR].put_nowait(message)
        task = asyncio.create_task(tracker._track_single_book(PAIR))
        try:
            await asyncio.sleep(0)
            self.assertGreater(metrics.last_applied_timestamp, 0)
            self.assertEqual(tracker._order_books[PAIR].get_vwap_for_volume(True, 1).result_price, 101)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_shared_amount_honors_both_native_budget_checkers_and_lot_grids(self):
        from hummingbot.connector.trading_rule import TradingRule

        connectors = {"maker": self.connector("bybit"), "taker": self.connector("binance")}
        for connector in connectors.values():
            connector._account_balances["USDT"] = D("10")
            connector._account_available_balances["USDT"] = D("10")
            connector.account_fee_rates(PAIR)
            connector._account_fee_cache[PAIR] = (D("0.0004"), D("0.0005"), time.monotonic())
        for name, step in (("maker", "0.003"), ("taker", "0.002")):
            connectors[name]._trading_rules[PAIR] = TradingRule(
                trading_pair=PAIR, min_order_size=D(step), min_price_increment=D("0.01"),
                min_base_amount_increment=D(step), min_notional_size=D("5"),
                buy_order_collateral_token="USDT", sell_order_collateral_token="USDT")
        config = XEMMPerpTieredScannerConfig(cycle_notional_cap_quote=D("15"), leverage=5)
        strategy = SimpleNamespace(config=config, connectors=connectors, _entry_reservations={},
                                   _spread_engine=SimpleNamespace(total_notional_budget=lambda: D("100")),
                                   market_data_provider=SimpleNamespace(get_price_by_type=lambda *args: D("100")))
        layout = dict(mid_price=D("100"), maker_side=TradeType.BUY, maker_connector="maker", taker_connector="taker")
        amount = XEMMPerpTieredScanner._affordable_entry_amount(strategy, PAIR, layout, D("1"))
        self.assertEqual(amount, D("0.150"))
        connectors["taker"]._account_available_balances["USDT"] = D("1")
        self.assertEqual(XEMMPerpTieredScanner._affordable_entry_amount(strategy, PAIR, layout, D("1")), 0)

    async def test_quote_fee_conversion_includes_negative_rebate(self):
        event = SimpleNamespace(trading_pair=PAIR, price=D("100"), amount=D("1"),
                                trade_fee=AddedToCostTradeFee(percent=D("-0.0001")))
        self.assertEqual(XEMMPerpTieredScanner._fill_fee_in_quote(event), D("-0.01"))

    async def test_shutdown_rest_reconciles_missed_fill_on_lost_cancelled_order(self):
        connector = self.connector("bybit")
        order = InFlightOrder(client_order_id="close-1", exchange_order_id="exchange-1", trading_pair=PAIR,
                              order_type=OrderType.LIMIT_MAKER, trade_type=TradeType.SELL,
                              amount=D("1"), price=D("100"), creation_timestamp=0, initial_state=OrderState.OPEN)
        connector._order_tracker._lost_orders[order.client_order_id] = order
        config = XEMMPerpTieredScannerConfig()
        hm = HedgeManager(config, {"bybit": connector}, Mock(), Mock(), Mock())
        hm.completed_hedges["e1"] = dict(eid="e1", pair=PAIR, amount=D("1"), maker_amount=D("1"),
                                         taker_amount=D("1"), maker_cn="bybit", taker_cn="bybit",
                                         maker_side=TradeType.BUY, maker_entry=D("99"), taker_entry=D("101"))
        hm._register_close_order("close-1", "e1", "maker", True, D("1"), D("100"), 0)
        connector._all_trade_updates_for_order = AsyncMock(return_value=[TradeUpdate(
            trade_id="fill-1", client_order_id="close-1", exchange_order_id="exchange-1", trading_pair=PAIR,
            fill_timestamp=1, fill_price=D("100"), fill_base_amount=D("0.4"), fill_quote_amount=D("40"),
            fee=AddedToCostTradeFee(percent=D("0.0004")))])
        connector._request_order_status = AsyncMock(return_value=OrderUpdate(
            trading_pair=PAIR, update_timestamp=2, new_state=OrderState.CANCELED, client_order_id="close-1",
            exchange_order_id="exchange-1"))
        strategy = SimpleNamespace(connectors={"bybit": connector}, _hedge_manager=hm, current_timestamp=2,
                                   _terminal_order_events={}, logger=lambda: Mock())
        self.assertTrue(await XEMMPerpTieredScanner._reconcile_native_order(strategy, "bybit", order))
        self.assertEqual(hm.close_fills["e1"]["maker"]["base"], D("0.4"))
        self.assertEqual(hm.close_fills["e1"]["maker"]["fee"], D("0.016"))
        self.assertFalse(hm._live_orders("e1"))

    async def test_executor_retains_level_goal_plus_exit_costs_and_stops_on_stale_book(self):
        from hummingbot.strategy_v2.executors.data_types import ConnectorPair
        from hummingbot.strategy_v2.executors.xemm_executor.data_types import XEMMExecutorConfig
        from hummingbot.strategy_v2.models.base import RunnableStatus

        connectors = {"bybit_perpetual": self.connector("bybit"), "binance_perpetual": self.connector("binance")}
        config = XEMMPerpTieredScannerConfig(maker_connector="bybit_perpetual", taker_connector="binance_perpetual")
        strategy = SimpleNamespace(connectors=connectors, config=config, current_timestamp=1, _is_stop_triggered=False,
                                   _spread_engine=SimpleNamespace(books_fresh=lambda pair: True,
                                      fee_rates=lambda cn, pair: (D("0.0004"), D("0.0005"))), cancel=Mock())
        executor = PerpXEMMExecutor(strategy, XEMMExecutorConfig(
            timestamp=0, buying_market=ConnectorPair(connector_name="bybit_perpetual", trading_pair=PAIR),
            selling_market=ConnectorPair(connector_name="binance_perpetual", trading_pair=PAIR),
            maker_side=TradeType.BUY, order_amount=D("0.15"), target_profitability=D("0.004"),
            min_profitability=D("0.003"), max_profitability=D("0.007")))
        executor.get_price = Mock(return_value=D("100"))
        executor.get_resulting_price_for_amount = AsyncMock(return_value=D("101"))
        await executor.update_prices_and_tx_costs()
        self.assertEqual(executor.config.min_profitability, D("0.0065"))
        self.assertEqual(executor._tx_cost_pct, D("0.0009"))
        executor._status = RunnableStatus.RUNNING
        executor.control_maker_order = AsyncMock()
        strategy._spread_engine.books_fresh = lambda pair: False
        await executor.control_task()
        executor.control_maker_order.assert_not_awaited()

    async def test_entry_forecast_requires_full_cycle_costs_and_absolute_goal(self):
        book = OrderBook()
        book.apply_snapshot([OrderBookRow(101, 10, 1)], [OrderBookRow(102, 10, 1)], 1)
        config = XEMMPerpTieredScannerConfig()
        strategy = SimpleNamespace(config=config, logger=lambda: Mock(),
                                   market_data_provider=SimpleNamespace(get_price_by_type=lambda *args: D("100"),
                                                                        get_order_book=lambda *args: book),
                                   _spread_engine=SimpleNamespace(fee_rates=lambda *args: (D("0.0004"), D("0.0005"))))
        layout = dict(maker_side=TradeType.BUY, maker_connector="maker", taker_connector="taker")
        result = XEMMPerpTieredScanner._entry_cycle_projection(strategy, PAIR, layout, D("0.15"), D("0.0005"))
        self.assertEqual(result["goal"], D("0.02"))
        self.assertEqual(result["net"], D("0.0987"))

    async def test_bybit_snapshot_and_diff_timestamps_use_seconds(self):
        from hummingbot.connector.derivative.bybit_perpetual.bybit_perpetual_api_order_book_data_source import (
            BybitPerpetualAPIOrderBookDataSource,
        )
        connector = self.connector("bybit")
        source = BybitPerpetualAPIOrderBookDataSource(trading_pairs=[PAIR], connector=connector,
                                                     api_factory=connector._web_assistants_factory)
        source._request_order_book_snapshot = AsyncMock(return_value={"result": {
            "ts": 1700000000000, "b": [["100", "1"]], "a": [["101", "1"]]}})
        snapshot = await source._order_book_snapshot(PAIR)
        queue = asyncio.Queue()
        await source._parse_order_book_diff_message({"type": "delta", "topic": "orderbook.50.TESTUSDT",
                                                    "ts": 1700000001000,
                                                    "data": {"b": [["100", "2"]], "a": []}}, queue)
        diff = queue.get_nowait()
        self.assertEqual(snapshot.timestamp, 1700000000)
        self.assertEqual(diff.timestamp, 1700000001)
        self.assertGreater(diff.update_id, snapshot.update_id)


if __name__ == "__main__":
    unittest.main()
