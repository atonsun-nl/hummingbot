"""Exercise production class bodies with connector doubles, without Cython binaries."""

import ast
import asyncio
import importlib.util
import logging
import sys
import time
import unittest
from collections import deque
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN
from enum import Enum
from pathlib import Path
from types import MappingProxyType, ModuleType, SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch


V4 = Path(__file__).parents[3] / "scripts" / "xemm_perp_v4"
SPEC = importlib.util.spec_from_file_location("v4_lifecycle_math", V4 / "execution_math.py")
MATH = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MATH)
D = Decimal
PAIR = "TEST-USDT"
LIGHTER = "lighter_perpetual"
LIGHTER_PAIR = "TEST-USDC"
LIGHTER_SOURCE = V4.parents[1] / "hummingbot" / "connector" / "derivative" / LIGHTER


class TradeType(Enum):
    BUY = 1
    SELL = 2


class PositionMode(Enum):
    HEDGE = 1
    ONEWAY = 2


class PositionAction(Enum):
    CLOSE = 1
    NIL = 2


class OrderType(Enum):
    MARKET = 1
    LIMIT_MAKER = 2
    LIMIT = 3

    def is_limit_type(self):
        return self == self.LIMIT_MAKER


class PriceType(Enum):
    BestBid = 1
    BestAsk = 2
    MidPrice = 3


class AccountEvent(Enum):
    PositionModeChangeSucceeded = 1
    PositionModeChangeFailed = 2


class CloseType(Enum):
    COMPLETED = 1
    EARLY_STOP = 2
    POSITION_HOLD = 3
    INSUFFICIENT_BALANCE = 4
    FAILED = 5


def production_class(filename, classname, **extra):
    # Only imports/bases are substituted. Compile every production method intact;
    # no AST rewriting of the trading logic and no copy of its implementation.
    tree = ast.parse((V4 / filename).read_text(encoding="utf-8"))
    definition = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == classname)
    namespace = dict(globals(), StrategyV2Base=object, XEMMExecutor=object,
                     asyncio=asyncio, logging=logging, time=time, deque=deque, ROUND_CEILING=ROUND_CEILING,
                     MappingProxyType=MappingProxyType,
                     FundingCarryEngine=lambda *args: NS(),
                     EventForwarder=lambda callback: callback,
                     maker_exit_for_target=MATH.maker_exit_for_target,
                     round_trip_projection=MATH.round_trip_projection,
                     common_base_amount=MATH.common_base_amount,
                     is_lighter=MATH.is_lighter, scanner_pair=MATH.scanner_pair,
                     venue_pair=MATH.venue_pair, quote_to_usdt=MATH.quote_to_usdt,
                     is_perpetual_connector=lambda name: True, **extra)
    future = ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0)
    module = ast.fix_missing_locations(ast.Module(body=[future, definition], type_ignores=[]))
    exec(compile(module, str(V4 / filename), "exec"), namespace)
    return namespace[classname]


HedgeManager = production_class("hedge_manager.py", "HedgeManager")
Strategy = production_class("main.py", "XEMMPerpTieredScanner")
RiskManager = production_class("risk_manager.py", "RiskManager")
PerpExecutor = production_class("perp_executor.py", "PerpXEMMExecutor")
SpreadEngine = production_class("spread_engine.py", "SpreadEngine")


class Connector:
    def __init__(self, name, amount):
        self.name = name
        self.ready = True
        self.position_mode = PositionMode.HEDGE
        self.account_positions = {PAIR + ("LONG" if amount > 0 else "SHORT"):
                                  NS(trading_pair=PAIR, amount=amount, entry_price=D("100"))}
        self.trading_rules = {PAIR: NS(min_order_size=D("0.001"))}
        self.orders = {}
        self._order_tracker = NS(all_fillable_orders=self.orders, lost_orders={})
        self.sent, self.cancelled, self.listeners = [], [], {}

    @property
    def in_flight_orders(self):
        return {oid: order for oid, order in self.orders.items() if not order.is_done}

    def quantize_order_amount(self, pair, amount):
        return (amount / D("0.001")).to_integral_value(rounding=ROUND_DOWN) * D("0.001")

    def quantize_order_price(self, pair, price):
        return (price / D("0.01")).to_integral_value(rounding=ROUND_DOWN) * D("0.01")

    def get_order_price_quantum(self, pair, price):
        return D("0.01")

    def submit(self, side, pair, amount, **kwargs):
        oid = f"{self.name}-{len(self.sent)}"
        order = NS(trading_pair=pair, amount=amount, executed_amount_base=D("0"),
                   order_fills={}, is_done=False, is_filled=False, order_type=kwargs["order_type"])
        self.orders[oid] = order
        self.sent.append(NS(oid=oid, amount=amount, side=side, **kwargs))
        return oid

    def buy(self, pair, amount, **kwargs):
        return self.submit(TradeType.BUY, pair, amount, **kwargs)

    def sell(self, pair, amount, **kwargs):
        return self.submit(TradeType.SELL, pair, amount, **kwargs)

    def cancel(self, pair, oid):
        self.cancelled.append(oid)

    def supported_position_modes(self):
        return [PositionMode.HEDGE, PositionMode.ONEWAY]

    def add_listener(self, tag, listener):
        self.listeners[tag] = listener

    def remove_listener(self, tag, listener):
        self.listeners.pop(tag, None)

    def set_position_mode(self, mode):
        self.requested_mode = mode


class Prices:
    def __init__(self):
        self.prices = {"maker": [D("100.1"), D("100.2")], "taker": [D("100.7"), D("100.8")]}
        self.depth = D("100")

    def get_price_by_type(self, cn, pair, kind):
        bid, ask = self.prices[cn]
        return bid if kind == PriceType.BestBid else ask if kind == PriceType.BestAsk else (bid + ask) / 2

    def get_order_book(self, cn, pair):
        def vwap(is_buy, volume):
            return NS(result_price=self.prices[cn][int(is_buy)], result_volume=min(D(str(volume)), self.depth))
        return NS(get_vwap_for_volume=vwap)


def setup(mode=PositionMode.HEDGE):
    config = NS(maker_connector="maker", taker_connector="taker", position_mode=mode,
                maker_fee_pct=D("0.0002"), taker_fee_pct=D("0.0005"), slippage_buffer_pct=D("0.0005"),
                min_holding_time=0, max_holding_time=300, min_close_profit_pct=D("0.0005"),
                force_market_close_on_timeout=False, market_close_on_requeue_exhaustion=False,
                max_close_requeue_attempts=5, close_order_timeout_sec=15, max_close_loss_pct=D("0"),
                funding_carry_enabled=False, close_leadlag_gate_enabled=False,
                min_close_profit_quote=D("0.02"), max_cycle_loss_quote=D("0"),
                max_book_age_sec=2, max_fee_age_sec=900, require_account_fees=True,
                profit_market_close_enabled=False, pair_rotation_cooldown_sec=60,
                max_completed_cycles=3, pilot_duration_sec=1800, entries_enabled=True,
                cycle_notional_cap_quote=D("15"), leverage=5, flatten_external_positions_on_stop=False)
    connectors = {"maker": Connector("maker", D("1")), "taker": Connector("taker", D("-1"))}
    for conn in connectors.values():
        conn.position_mode = mode
        if mode == PositionMode.ONEWAY:
            conn.account_positions = {PAIR: next(iter(conn.account_positions.values()))}
    prices = Prices()
    engine = NS(tick_adjusted_price=lambda cn, pair, price, side, **kw: price,
                book_age=lambda cn, pair: 0,
                fee_rates=lambda cn, pair: (config.maker_fee_pct, config.taker_fee_pct))
    manager = HedgeManager(config, connectors, prices, engine, Mock())
    manager.completed_hedges["e1"] = dict(
        eid="e1", pair=PAIR, amount=D("1"), created=0, maker_cn="maker", taker_cn="taker",
        maker_side=TradeType.BUY, maker_entry=D("100"), taker_entry=D("101"), entry_fee_quote=D("0.0705"),
        long_cn="maker", short_cn="taker", long_entry=D("100"), short_entry=D("101"), requeue_count=0)
    return manager, connectors, prices


def fill(manager, connector, oid, amount, price, trade_id, deliver=True, terminal=False):
    amount, price = D(amount), D(price)
    order = connector.orders[oid]
    fee = amount * price * (D("0.0002") if order.order_type == OrderType.LIMIT_MAKER else D("0.0005"))
    def fee_in_quote(trading_pair, price, order_amount, token, rate_source=None):
        return fee

    order.executed_amount_base += amount
    order.order_fills[trade_id] = NS(fill_price=price, fill_base_amount=amount, fill_timestamp=1,
                                    trade_id=trade_id, fee=NS(fee_amount_in_token=fee_in_quote))
    if terminal:
        order.is_done = order.is_filled = True
    if deliver:
        manager.record_close_fill(oid, price, amount, fee_quote=fee, exchange_trade_id=trade_id, timestamp=1)
    return fee


class CloseLifecycleTests(unittest.TestCase):
    def test_mixed_quote_inventory_closes_and_settles_in_usdt(self):
        for leg in ("maker", "taker"):
            with self.subTest(lighter_leg=leg):
                manager, connectors, prices = setup(PositionMode.ONEWAY)
                lighter = connectors.pop(leg)
                connectors[LIGHTER] = lighter
                position = lighter.account_positions.pop(PAIR)
                position.trading_pair = LIGHTER_PAIR
                lighter.account_positions[LIGHTER_PAIR] = position
                lighter.trading_rules[LIGHTER_PAIR] = lighter.trading_rules.pop(PAIR)
                prices.prices[LIGHTER] = prices.prices.pop(leg)
                info = manager.completed_hedges["e1"]
                info[leg + "_cn"] = LIGHTER
                info.update(maker_entry_fee=D("0.02"), taker_entry_fee=D("0.05"))
                self.assertEqual(manager._get_pos_size(LIGHTER, PAIR), D("1"))

                quote_rate = lambda cn, pair: D("0.98") if cn == LIGHTER else D("1")
                with patch.dict(HedgeManager._quote_rates.__globals__, quote_to_usdt=quote_rate):
                    for role, price in (("maker", "102"), ("taker", "100")):
                        cn = info[role + "_cn"]
                        connector = connectors[cn]
                        oid = manager._send_close("e1", info, role, D("1"), now=1)
                        self.assertEqual(connector.orders[oid].trading_pair, MATH.venue_pair(cn, PAIR))
                        self.assertEqual(connector.sent[0].position_action, PositionAction.CLOSE)
                        self.assertEqual(connector.sent[0].side, TradeType.SELL if role == "maker" else TradeType.BUY)
                        fill(manager, connector, oid, "1", price, trade_id=role, deliver=False, terminal=True)
                    for connector in connectors.values():
                        connector.account_positions.clear()
                    manager._try_settle(now=2)

                maker_rate = quote_rate(info["maker_cn"], PAIR)
                taker_rate = quote_rate(info["taker_cn"], PAIR)
                expected = D("1.929") * maker_rate + D("0.9") * taker_rate
                self.assertEqual(manager.realized_pnl_quote_total, expected)
                self.assertEqual(manager.realized_hedge_count, 1)

    def test_terminal_event_clears_only_order_status_quarantine(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        oid = connectors["maker"].sent[0].oid
        manager.close_order_index[oid]["status_uncertain"] = True
        info = manager.completed_hedges["e1"]
        info["order_status_quarantine"] = True
        info["reconciliation_required"] = True
        connectors["maker"].orders[oid].is_done = True
        manager.record_close_cancel(oid, 1)
        manager._reconcile_close_orders(2)
        self.assertFalse(info.get("reconciliation_required", False))
        self.assertFalse(manager._live_orders("e1"))

    def test_profitable_market_exit_submits_both_legs_without_emergency_flags(self):
        manager, connectors, prices = setup()
        prices.prices["maker"] = [D("100.3"), D("100.4")]
        manager.config.profit_market_close_enabled = True
        manager.close_hedges_by_executable_pnl([], 0)
        for connector in connectors.values():
            self.assertEqual(len(connector.sent), 1)
            self.assertEqual(connector.sent[0].order_type, OrderType.MARKET)
        self.assertEqual(manager.settling["e1"]["exit_reason"], "PROFIT_MARKET")
        manager.close_hedges_by_executable_pnl([], 1)
        self.assertEqual(sum(len(c.sent) for c in connectors.values()), 2)

    def test_profit_market_cancels_limit_and_waits_for_terminal_event(self):
        manager, connectors, prices = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        oid = connectors["maker"].sent[0].oid
        prices.prices["maker"] = [D("100.3"), D("100.4")]
        manager.config.profit_market_close_enabled = True
        manager.completed_hedges["e1"]["next_close_retry_ts"] = 1000
        manager.close_hedges_by_executable_pnl([], 1)
        self.assertIn(oid, connectors["maker"].cancelled)
        self.assertFalse(connectors["taker"].sent)
        manager.close_hedges_by_executable_pnl([], 2)
        self.assertEqual(len(connectors["maker"].sent), 1)
        connectors["maker"].orders[oid].is_done = True
        manager.record_close_cancel(oid, 2)
        manager.close_hedges_by_executable_pnl([], 3)
        self.assertEqual(connectors["maker"].sent[-1].order_type, OrderType.MARKET)
        self.assertEqual(len(connectors["taker"].sent), 1)

    def test_profit_disappearing_during_cancel_does_not_force_market(self):
        manager, connectors, prices = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        oid = connectors["maker"].sent[0].oid
        manager.config.profit_market_close_enabled = True
        prices.prices["maker"] = [D("100.3"), D("100.4")]
        manager.close_hedges_by_executable_pnl([], 1)
        prices.prices["taker"][1] = D("102")
        connectors["maker"].orders[oid].is_done = True
        manager.record_close_cancel(oid, 2)
        manager.close_hedges_by_executable_pnl([], 3)
        self.assertEqual(len(connectors["maker"].sent), 1)
        self.assertFalse(connectors["taker"].sent)

    def test_stale_book_cancels_ordinary_limit_and_makes_pnl_unavailable(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        manager.config.profit_market_close_enabled = True
        manager.spread_engine.book_age = lambda cn, pair: 2.1
        manager.close_hedges_by_executable_pnl([], 1)
        self.assertIn(connectors["maker"].sent[0].oid, connectors["maker"].cancelled)
        self.assertFalse(manager.unrealized_pnl_quote().is_finite())
        self.assertEqual(manager.exit_snapshots["e1"]["reason"], "STALE_BOOK")
        self.assertFalse(connectors["taker"].sent)

    def test_missing_fees_blocks_profit_exit_but_not_partial_residual(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        oid = connectors["maker"].sent[0].oid
        manager.spread_engine.fee_rates = lambda cn, pair: None
        manager.close_hedges_by_executable_pnl([], 1)
        self.assertEqual(manager.exit_snapshots["e1"]["reason"], "ACCOUNT_FEES_UNAVAILABLE")
        fill(manager, connectors["maker"], oid, "0.4", "100.2", "race")
        self.assertEqual(connectors["taker"].sent[0].amount, D("0.4"))

    def test_quote_loss_budget_stops_entries_and_requests_both_market_closes(self):
        manager, connectors, prices = setup()
        manager.config.max_cycle_loss_quote = D("0.20")
        prices.prices["taker"][1] = D("102")
        manager.close_hedges_by_executable_pnl([], 0)
        self.assertEqual(manager.entry_halt_reason, "cycle_loss_budget")
        self.assertEqual(manager.settling["e1"]["exit_reason"], "LOSS_BUDGET")
        self.assertEqual(sum(len(c.sent) for c in connectors.values()), 2)

    def test_one_rejected_market_leg_remains_managed(self):
        manager, connectors, prices = setup()
        prices.prices["maker"] = [D("100.3"), D("100.4")]
        manager.config.profit_market_close_enabled = True
        original = connectors["taker"].buy
        connectors["taker"].buy = Mock(side_effect=RuntimeError("submission failed"))
        manager.close_hedges_by_executable_pnl([], 0)
        self.assertIn("e1", manager.settling)
        connectors["taker"].buy = original
        manager.close_hedges_by_executable_pnl([], 1)
        self.assertEqual(len(connectors["maker"].sent), 1)
        self.assertEqual(len(connectors["taker"].sent), 1)

    def test_holding_timeout_still_closes_both_legs_without_fx(self):
        manager, connectors, _ = setup()
        manager.config.force_market_close_on_timeout = True
        manager._quote_rates = Mock(side_effect=ValueError("stale USDC-USDT"))
        manager.close_hedges_by_executable_pnl([], 350)
        manager.close_hedges_by_executable_pnl([], 351)
        self.assertEqual([len(connector.sent) for connector in connectors.values()], [1, 1])
        for connector in connectors.values():
            self.assertEqual(connector.sent[0].amount, D("1"))
            self.assertEqual(connector.sent[0].order_type, OrderType.MARKET)

    def test_final_pnl_waits_for_fx_and_uses_settlement_rate_once(self):
        manager, connectors, _ = setup()
        manager.config.force_market_close_on_timeout = True
        rate = D("0.98")
        unavailable = False

        def rates(_):
            if unavailable:
                raise ValueError("USDC-USDT unavailable")
            return rate, D("1")

        manager._quote_rates = rates
        manager.close_hedges_by_executable_pnl([], 350)
        maker, taker = connectors["maker"], connectors["taker"]
        self.assertEqual(OrderType.MARKET, maker.sent[0].order_type)
        fill(manager, maker, maker.sent[0].oid, "0.4", "101", "partial")
        rate = D("0.99")
        fill(manager, maker, maker.sent[0].oid, "0.6", "102", "maker-end", terminal=True)
        fill(manager, taker, taker.sent[0].oid, "1", "100", "taker-end", terminal=True)
        for connector in connectors.values():
            connector.account_positions.clear()
        unavailable = True
        manager._try_settle(352)
        self.assertEqual(0, manager.realized_hedge_count)
        rate, unavailable = D("0.97"), False
        manager._try_settle(353)
        manager._try_settle(354)
        expected = (D("1.6") - D("0.0508")) * rate + D("1") - D("0.05") - D("0.0705")
        self.assertEqual(expected, manager.realized_pnl_quote_total)
        self.assertEqual(1, manager.realized_hedge_count)

    def test_absolute_goal_overrides_small_percentage(self):
        manager, connectors, _ = setup()
        manager.config.min_close_profit_quote = D("1")
        manager.config.profit_market_close_enabled = True
        manager.close_hedges_by_executable_pnl([], 0)
        self.assertFalse(connectors["maker"].sent)
        self.assertEqual(manager.exit_snapshots["e1"]["goal"], D("1"))

    def test_two_rejected_market_orders_without_fills_require_new_profit_check(self):
        manager, connectors, prices = setup()
        manager.config.profit_market_close_enabled = True
        prices.prices["maker"] = [D("100.3"), D("100.4")]
        manager.close_hedges_by_executable_pnl([], 0)
        for connector in connectors.values():
            oid = connector.sent[0].oid
            connector.orders[oid].is_done = True
            manager.record_close_failure(oid, 1)
            manager.close_order_index[oid]["rest_terminal_confirmed"] = True
        prices.prices["taker"][1] = D("102")
        manager.close_hedges_by_executable_pnl([], 2)
        self.assertEqual(sum(len(c.sent) for c in connectors.values()), 2)

    def test_exit_snapshot_cannot_be_mutated_after_capture(self):
        manager, _, _ = setup()
        snapshot = manager._exit_snapshot(manager.completed_hedges["e1"], 0)
        with self.assertRaises(TypeError):
            snapshot["goal"] = D("-1")
        with self.assertRaises(TypeError):
            snapshot["market"]["net"] = D("1000")

    def test_rejected_market_attempt_after_balanced_limit_partials_rechecks_profit(self):
        manager, connectors, prices = setup()
        maker, taker = connectors["maker"], connectors["taker"]
        manager.close_hedges_by_executable_pnl([], 0)
        limit = maker.sent[0].oid
        fill(manager, maker, limit, "0.4", "100.2", "limit-part")
        fill(manager, taker, taker.sent[0].oid, "0.4", "100.8", "hedge-part", terminal=True)
        maker.orders[limit].is_done = True
        manager.record_close_cancel(limit, 1)
        manager.config.profit_market_close_enabled = True
        prices.prices["maker"] = [D("100.3"), D("100.4")]
        manager.close_hedges_by_executable_pnl([], 2)
        self.assertEqual(manager.settling["e1"]["market_attempt_start"], (D("0.4"), D("0.4")))
        for connector in connectors.values():
            oid = connector.sent[-1].oid
            connector.orders[oid].is_done = True
            manager.record_close_failure(oid, 3)
            manager.close_order_index[oid]["rest_terminal_confirmed"] = True
        prices.prices["taker"][1] = D("102")
        manager.close_hedges_by_executable_pnl([], 4)
        self.assertEqual(len(maker.sent), 2)
        self.assertEqual(len(taker.sent), 2)

    def test_active_entry_loss_is_in_pnl_and_waits_for_entry_handoff(self):
        manager, connectors, prices = setup()
        manager.completed_hedges.clear()
        manager.config.max_cycle_loss_quote = D("0.20")
        prices.prices["taker"][1] = D("105")
        executor = NS(id="active", is_done=False, close_type=None,
                      config=NS(order_amount=D("0.15"), timestamp=0, maker_side=TradeType.BUY,
                                buying_market=NS(connector_name="maker", trading_pair=PAIR),
                                selling_market=NS(connector_name="taker", trading_pair=PAIR)),
                      custom_info=dict(maker_filled_base=D("0.1"), taker_filled_base=D("0.1"),
                                       maker_avg_fill_price=D("100"), taker_avg_fill_price=D("101"),
                                       entry_fee_quote=D("0.00705")))
        manager.close_hedges_by_executable_pnl([executor], 0)
        self.assertIn("active", manager.entry_risk_exit_ids)
        self.assertEqual(manager.entry_halt_reason, "cycle_loss_budget")
        self.assertLess(manager.unrealized_pnl_quote(), D("-0.20"))
        self.assertFalse(any(c.sent for c in connectors.values()))
        # A late entry fill before cancellation confirmation belongs to the handoff.
        executor.custom_info["maker_filled_base"] = D("0.12")
        executor.is_done = True
        manager.close_hedges_by_executable_pnl([executor], 1)
        fill(manager, connectors["maker"], connectors["maker"].sent[0].oid, "0.02", "100.1", "residual", terminal=True)
        manager.record_close_complete(connectors["maker"].sent[0].oid, 1)
        fill(manager, connectors["taker"], connectors["taker"].sent[0].oid, "0.1", "105", "risk-taker", terminal=True)
        self.assertEqual(sum((o.amount for o in connectors["maker"].sent), D("0")), D("0.12"))
        self.assertEqual(sum((o.amount for o in connectors["taker"].sent), D("0")), D("0.1"))

    def test_terminal_object_is_retained_after_native_cache_eviction(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        oid = connectors["maker"].sent[0].oid
        manager._reconcile_close_orders(1)
        tracked = connectors["maker"].orders.pop(oid)
        tracked.is_done = True
        manager._reconcile_close_orders(2)
        self.assertTrue(manager.close_order_index[oid]["terminal"])
        self.assertFalse(manager._live_orders("e1"))

    def test_actual_fee_replaces_estimate_on_tracker_replay(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        oid = connectors["maker"].sent[0].oid
        manager.record_close_fill(oid, D("100"), D("0.4"), exchange_trade_id="fee", flush=False)
        manager.record_close_fill(oid, D("100"), D("0.4"), fee_quote=D("-0.01"), exchange_trade_id="fee", flush=False)
        self.assertEqual(manager.close_fills["e1"]["maker"]["base"], D("0.4"))
        self.assertEqual(manager.close_fills["e1"]["maker"]["fee"], D("-0.01"))
        self.assertFalse(manager._estimated_close_fees)

    def test_position_lookup_handles_both_modes_and_signs(self):
        for mode in PositionMode:
            manager, _, _ = setup(mode)
            self.assertEqual(manager._get_pos_size("maker", PAIR, "LONG"), D("1"))
            self.assertEqual(manager._get_pos_size("taker", PAIR, "SHORT"), D("1"))
            self.assertEqual(manager._get_pos_size("taker", PAIR, "LONG"), D("0"))

    def test_position_side_also_supports_unsigned_hedge_amount(self):
        manager, connectors, _ = setup()
        connectors["taker"].account_positions = {PAIR + "SHORT": NS(
            trading_pair=PAIR, amount=D("1"), position_side=NS(name="SHORT"))}
        self.assertEqual(manager._get_pos_size("taker", PAIR, "SHORT"), D("1"))

    def test_empty_trade_id_fallback_matches_replayed_tracker_fill(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        oid = connectors["maker"].sent[0].oid
        manager.record_close_fill(oid, D("100.20"), D("0.40"), TradeType.SELL, timestamp=1)
        manager.record_close_fill(oid, D("100.2"), D("0.4"), timestamp=1.0)
        self.assertEqual(len(connectors["taker"].sent), 1)

    def test_missing_position_volume_blocks_new_entries_without_synthetic_fills(self):
        manager, connectors, _ = setup()
        connectors["maker"].account_positions.clear()
        self.assertTrue(manager.blocks_pair(PAIR))
        manager._try_settle(2)
        self.assertEqual(manager.realized_hedge_count, 0)

    def test_registration_keeps_unhedged_entry_residual(self):
        manager, connectors, _ = setup()
        manager.completed_hedges.clear()
        config = NS(order_amount=D("1"), timestamp=0, maker_side=TradeType.BUY,
                    buying_market=NS(connector_name="maker", trading_pair=PAIR),
                    selling_market=NS(connector_name="taker", trading_pair=PAIR))
        executor = NS(id="e1", is_done=True, close_type=CloseType.POSITION_HOLD, config=config,
                      custom_info=dict(maker_filled_base=D("1"), taker_filled_base=D("0.4"),
                                       maker_avg_fill_price=D("100"), taker_avg_fill_price=D("101"),
                                       entry_fee_quote=D("0.04")))
        manager.close_hedges_by_executable_pnl([executor], 0)
        self.assertEqual(connectors["maker"].sent[0].amount, D("0.6"))
        self.assertEqual(connectors["maker"].sent[0].order_type, OrderType.MARKET)
        self.assertTrue(manager.blocks_pair(PAIR))

    def test_zero_position_cache_cannot_realize_without_fills(self):
        manager, connectors, _ = setup(PositionMode.ONEWAY)
        for connector in connectors.values():
            connector.account_positions.clear()
        manager._move_to_settling("e1", 0)
        manager._try_settle(1)
        manager._try_settle(2)
        self.assertIn("e1", manager.settling)
        self.assertEqual(manager.realized_hedge_count, 0)

    def test_partial_fills_hedge_immediately_and_reserve_inflight_quantities(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        maker, taker = connectors["maker"], connectors["taker"]
        oid = maker.sent[0].oid
        fill(manager, maker, oid, "0.4", "100.2", "m1")
        self.assertEqual([order.amount for order in taker.sent], [D("0.4")])
        manager.record_close_fill(oid, D("100.2"), D("0.4"), exchange_trade_id="m1", timestamp=1)
        self.assertEqual(len(taker.sent), 1)
        fill(manager, maker, oid, "0.3", "100.2", "m2")
        self.assertEqual([order.amount for order in taker.sent], [D("0.4"), D("0.3")])
        manager.close_hedges_by_executable_pnl([], 2)
        self.assertEqual(len(taker.sent), 2)

    def test_unprofitable_quote_cancel_fill_race_and_residual_requeue(self):
        manager, connectors, prices = setup()
        maker, taker = connectors["maker"], connectors["taker"]
        manager.close_hedges_by_executable_pnl([], 0)
        oid = maker.sent[0].oid
        prices.prices["taker"][1] = D("101.5")
        manager.close_hedges_by_executable_pnl([], 1)
        self.assertIn(oid, maker.cancelled)
        manager.close_hedges_by_executable_pnl([], 2)
        self.assertEqual(len(maker.sent), 1)
        fill(manager, maker, oid, "0.4", "100.2", "m1")
        self.assertEqual(taker.sent[0].amount, D("0.4"))
        maker.orders[oid].is_done = True
        manager.record_close_cancel(oid, 2)
        fill(manager, taker, taker.sent[0].oid, "0.4", "100.8", "t1", terminal=True)
        manager.record_close_complete(taker.sent[0].oid, 2)
        prices.prices["taker"][1] = D("100.8")
        manager.close_hedges_by_executable_pnl([], 3)
        self.assertEqual(maker.sent[-1].amount, D("0.6"))

    def test_tracker_recovers_missing_fill_before_sending_residual(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        maker = connectors["maker"]
        fill(manager, maker, maker.sent[0].oid, "0.4", "100.2", "m1", deliver=False)
        manager.close_hedges_by_executable_pnl([], 1)
        self.assertEqual(connectors["taker"].sent[0].amount, D("0.4"))

    def test_terminal_order_with_missing_trade_details_stays_reserved(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        maker = connectors["maker"]
        order = maker.orders[maker.sent[0].oid]
        order.executed_amount_base = D("0.4")
        order.is_done = True
        manager.record_close_cancel(maker.sent[0].oid, 1)
        manager.close_hedges_by_executable_pnl([], 2)
        self.assertEqual(len(maker.sent), 1)
        self.assertTrue(manager.blocks_pair(PAIR))
        self.assertEqual(manager.realized_hedge_count, 0)

    def test_partial_cancelled_market_retries_only_unfilled_quantity(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        maker, taker = connectors["maker"], connectors["taker"]
        fill(manager, maker, maker.sent[0].oid, "0.4", "100.2", "m1")
        oid = taker.sent[0].oid
        fill(manager, taker, oid, "0.1", "100.8", "t1")
        taker.orders[oid].is_done = True
        manager.record_close_cancel(oid, 1)
        manager.close_hedges_by_executable_pnl([], 2)
        self.assertEqual(taker.sent[-1].amount, D("0.3"))

    def test_dust_is_not_rounded_up_or_forgotten(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        maker, taker = connectors["maker"], connectors["taker"]
        fill(manager, maker, maker.sent[0].oid, "0.0004", "100.2", "m1")
        self.assertFalse(taker.sent)
        self.assertTrue(manager.blocks_pair(PAIR))
        fill(manager, maker, maker.sent[0].oid, "0.0007", "100.2", "m2")
        self.assertEqual(taker.sent[0].amount, D("0.001"))
        self.assertIn("e1", manager.completed_hedges)

    def test_insufficient_depth_prevents_normal_close(self):
        manager, connectors, prices = setup()
        prices.depth = D("0.5")
        manager.close_hedges_by_executable_pnl([], 0)
        self.assertFalse(connectors["maker"].sent)

    def test_soft_timeout_does_not_force_market_loss(self):
        manager, connectors, prices = setup()
        prices.prices["taker"][1] = D("102")
        manager.close_hedges_by_executable_pnl([], 1000)
        self.assertFalse(connectors["maker"].sent)
        self.assertFalse(connectors["taker"].sent)

    def test_stop_does_not_duplicate_live_limit_or_market(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        maker, taker = connectors["maker"], connectors["taker"]
        manager.stopping = True
        fill(manager, maker, maker.sent[0].oid, "0.4", "100.2", "m1")
        self.assertFalse(taker.sent)
        manager.force_close_all(1)
        self.assertEqual(len(maker.sent), 1)
        self.assertEqual(taker.sent[0].amount, D("1"))
        manager.force_close_all(2)
        self.assertEqual(len(taker.sent), 1)

    def test_actual_negative_pnl_finalized_once_and_oneway_waits_for_flat(self):
        for mode in PositionMode:
            with self.subTest(mode=mode):
                manager, connectors, _ = setup(mode)
                manager.close_hedges_by_executable_pnl([], 0)
                maker, taker = connectors["maker"], connectors["taker"]
                fill(manager, maker, maker.sent[0].oid, "1", "100.2", "m1", terminal=True)
                manager.record_close_complete(maker.sent[0].oid, 1)
                fill(manager, taker, taker.sent[0].oid, "1", "101.5", "t1", terminal=True)
                manager.record_close_complete(taker.sent[0].oid, 1)
                manager._try_settle(2)
                self.assertEqual(manager.realized_hedge_count, 0)
                for connector in connectors.values():
                    connector.account_positions.clear()
                manager._try_settle(3)
                self.assertEqual(manager.realized_hedge_count, 1)
                self.assertEqual(manager.realized_pnl_quote_total, D("-0.44129"))
                manager._try_settle(4)
                self.assertEqual(manager.realized_hedge_count, 1)

    def test_settling_partial_pnl_includes_paid_and_remaining_costs(self):
        manager, connectors, _ = setup()
        manager.close_hedges_by_executable_pnl([], 0)
        maker, taker = connectors["maker"], connectors["taker"]
        fill(manager, maker, maker.sent[0].oid, "0.4", "100.2", "m1")
        fill(manager, taker, taker.sent[0].oid, "0.4", "100.8", "t1", terminal=True)
        expected = manager._round_trip_projection(manager.completed_hedges["e1"], D("100.1"), D("100.8"), False)["net"]
        manager._move_to_settling("e1", 1)
        self.assertFalse(manager.unrealized_pnl_quote().is_finite())
        manager._exit_snapshot(manager.settling["e1"], 2)
        self.assertEqual(manager.unrealized_pnl_quote(), expected)


class EntryAndModeTests(unittest.TestCase):
    def test_lighter_startup_subscribes_native_markets_and_requires_oneway_cross(self):
        config = NS(maker_connector="bybit_perpetual", taker_connector=LIGHTER, auto_discover_pairs=False,
                    position_mode=PositionMode.HEDGE, margin_mode="CROSS", max_ws_pairs=1, excluded_pairs="",
                    parse_scan_pairs=lambda: [LIGHTER_PAIR], parse_rest_discovery_pairs=lambda: ["ZZ-USDT"])
        with self.assertRaisesRegex(ValueError, "ONEWAY"):
            Strategy.init_markets(config)
        config.position_mode = PositionMode.ONEWAY
        Strategy.init_markets(config)
        self.assertEqual(Strategy.markets, {"bybit_perpetual": {PAIR}, LIGHTER: {LIGHTER_PAIR}})
        self.assertEqual(config.discovered_pairs, {PAIR, "ZZ-USDT"})
        self.assertEqual(config.rest_only_pairs, {"ZZ-USDT"})

    def test_lighter_entry_uses_native_pair_for_both_maker_directions(self):
        strategy = Strategy.__new__(Strategy)
        strategy.config = NS(maker_connector=LIGHTER, taker_connector="bybit_perpetual")
        strategy.current_timestamp = 1
        namespace = Strategy._build_executor_action.__globals__
        with patch.dict(namespace, ConnectorPair=NS, XEMMExecutorConfig=NS, CreateExecutorAction=NS,
                        PROFIT_BOUND_LOWER_BPS=D("0.001"), PROFIT_BOUND_UPPER_BPS=D("0.003")):
            for side in (TradeType.BUY, TradeType.SELL):
                for maker_cn, taker_cn in ((LIGHTER, "bybit_perpetual"), ("bybit_perpetual", LIGHTER)):
                    action = strategy._build_executor_action(PAIR, D("100"), side, D("0.003"), D("1"),
                                                             D("0.1"), maker_cn, taker_cn)
                    config = action.executor_config
                    pairs = {leg.connector_name: leg.trading_pair for leg in (config.buying_market, config.selling_market)}
                    self.assertEqual(pairs, {LIGHTER: LIGHTER_PAIR, "bybit_perpetual": PAIR})
                    maker = config.buying_market if side == TradeType.BUY else config.selling_market
                    self.assertEqual(maker.connector_name, maker_cn)

    def entry_strategy(self, mode, sell_spread=D("0.007")):
        hm, connectors, _ = setup(mode)
        hm.completed_hedges.clear()
        for connector in connectors.values():
            connector.account_positions.clear()
        strategy = Strategy.__new__(Strategy)
        strategy._terminal_order_events = {}
        strategy.config, strategy.connectors, strategy._hedge_manager = hm.config, connectors, hm
        strategy.current_timestamp = 11
        strategy.config.scan_interval = 5
        strategy.config.dynamic_resting_venue = False
        strategy._last_scan_ts = 10
        strategy._active_pairs = {PAIR}
        strategy._pair_quality_block_until = {}
        strategy._switching_pairs, strategy._pair_force_close_sent = set(), set()
        strategy._oneway_reservations = {}
        strategy._entry_reservations = {}
        strategy._entry_block_log = {}
        strategy._pilot_started_at = 0
        strategy._terminal_order_events = {}
        strategy._pair_leverage_ready = lambda pair, attempt=None: True
        strategy._affordable_entry_amount = lambda pair, layout, amount: amount
        strategy._entry_cycle_projection = lambda pair, layout, amount, target: dict(
            net=layout["spread"], goal=D("0.001"), basis=D("1"))
        strategy.logger = lambda: Mock()
        strategy._get_active_executors_for_pair = lambda pair: []
        strategy._risk_manager = NS(trading_halted=False, position_modes_ready=lambda: True)
        strategy._get_executors_for_pair = lambda pair: []
        strategy.get_all_executors = lambda: []
        strategy._get_active_buy_executors_by_level = lambda pair: {}
        strategy._get_active_sell_executors_by_level = lambda pair: {}
        strategy._cancel_stale_idle_executors = lambda pair: []
        strategy._notional_imbalance = lambda pair: D("0")
        strategy._spread_engine = NS(
            imbalance_cap=lambda: D("1000"), calculate_spread=lambda pair: (D("0.01"), 0, 0, D("100")),
            min_eligible_raw_spread=lambda pair: D("0.001"), cost_pct=lambda *args: D("0.001"),
            fee_rates=lambda *args: (strategy.config.maker_fee_pct, strategy.config.taker_fee_pct),
            parsed_buy_levels=[(D("0.001"), D("1")), (D("0.002"), D("1"))],
            parsed_sell_levels=[(D("0.001"), D("1")), (D("0.002"), D("1"))],
            level_notional=lambda *args: D("10"), taker_depth_ok=lambda *args: True,
            books_fresh=lambda pair: True, book_diagnostics=lambda pair: "book diagnostics")
        layouts = {
            "BUY_PRIMARY": dict(spread=D("0.005"), mid_price=D("100"), maker_side=TradeType.BUY,
                                maker_connector="maker", taker_connector="taker"),
            "SELL_PRIMARY": dict(spread=sell_spread, mid_price=D("100"), maker_side=TradeType.SELL,
                                 maker_connector="maker", taker_connector="taker"),
        }
        strategy._select_entry_layout = lambda pair, direction, now: layouts[direction]
        strategy._build_executor_action = lambda *args, **kwargs: NS(
            executor_config=NS(id=f"{args[2].name}:{args[3]}"), economic_side=kwargs["economic_side"])
        return strategy

    def test_entry_checks_are_discarded_after_rotation_or_early_skip(self):
        for reason in ("inactive", "switching", "stale", "blocked", "halted"):
            with self.subTest(reason=reason):
                strategy = self.entry_strategy(PositionMode.ONEWAY)
                task = Mock()
                strategy._entry_account_checks = {PAIR: ((), 0, task, ("BUY",))}
                if reason == "inactive":
                    strategy._active_pairs.clear()
                elif reason == "switching":
                    strategy._switching_pairs.add(PAIR)
                elif reason == "stale":
                    strategy._spread_engine.books_fresh = lambda pair: False
                elif reason == "blocked":
                    strategy._hedge_manager.blocks_pair = lambda pair: True
                else:
                    strategy._risk_manager.trading_halted = True
                strategy.determine_executor_actions()
                self.assertFalse(strategy._entry_account_checks)
                task.cancel.assert_called_once()

    def test_oneway_selects_best_candidate_and_reserves_before_next_tick(self):
        strategy = self.entry_strategy(PositionMode.ONEWAY)
        actions = strategy.determine_executor_actions()
        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0].economic_side, TradeType.SELL)
        self.assertFalse(strategy.determine_executor_actions())

    def test_both_modes_select_one_cycle_and_tie_prefers_buy(self):
        strategy = self.entry_strategy(PositionMode.ONEWAY, sell_spread=D("0.005"))
        actions = strategy.determine_executor_actions()
        self.assertEqual(actions[0].economic_side, TradeType.BUY)
        self.assertTrue(actions[0].executor_config.id.endswith("0.001"))
        strategy = self.entry_strategy(PositionMode.HEDGE)
        self.assertEqual(len(strategy.determine_executor_actions()), 1)

    def test_unconfirmed_mode_blocks_all_entry_actions(self):
        strategy = self.entry_strategy(PositionMode.HEDGE)
        strategy._risk_manager.position_modes_ready = lambda: False
        self.assertFalse(strategy.determine_executor_actions())

    def test_stale_entry_books_and_pending_budget_each_block_actions(self):
        strategy = self.entry_strategy(PositionMode.ONEWAY)
        strategy._spread_engine.books_fresh = lambda pair: False
        self.assertFalse(strategy.determine_executor_actions())
        strategy._spread_engine.books_fresh = lambda pair: True
        strategy._entry_reservations["pending"] = dict(pair="OTHER-USDT", notional=D("15"), balance_confirmed=False)
        self.assertFalse(strategy.determine_executor_actions())

    def test_entry_block_details_are_only_built_and_logged_once_per_minute(self):
        strategy = self.entry_strategy(PositionMode.ONEWAY)
        logger = Mock()
        strategy.logger = lambda: logger
        strategy._spread_engine.book_diagnostics = Mock(return_value="maker:stale taker:fresh")
        for now in range(61):
            strategy._log_entry_block(PAIR, "STALE_BOOK", now)
        self.assertEqual(logger.info.call_count, 2)
        self.assertEqual(strategy._spread_engine.book_diagnostics.call_count, 2)
        self.assertIn("maker:stale taker:fresh", logger.info.call_args.args[0])

    def test_deferred_leverage_logs_once_then_reports_success(self):
        hm, connectors, _ = setup()
        hm.config.perp_setup_validation_after_ticks = 3
        logger = Mock()
        risk = RiskManager(hm.config, connectors, logger)
        risk._confirmed_modes = set(connectors)
        for connector in connectors.values():
            connector.get_leverage = lambda pair: hm.config.leverage
        for tick in range(3, 303):
            risk.validate_perp_setup(tick, set(), lazy_setup=True)
        self.assertEqual(logger.info.call_count, 1)
        self.assertFalse(risk.perp_setup_validated)
        risk.validate_perp_setup(303, {PAIR}, lazy_setup=True)
        self.assertTrue(risk.perp_setup_validated)
        self.assertEqual(logger.info.call_count, 2)
        self.assertIn("Verified position_mode", logger.info.call_args.args[0])

    def test_pilot_cycle_and_time_limits_stop_new_entries(self):
        for trigger in ("cycles", "time", "loss"):
            strategy = self.entry_strategy(PositionMode.ONEWAY)
            if trigger == "cycles":
                strategy._hedge_manager.realized_hedge_count = 3
            elif trigger == "time":
                strategy.current_timestamp = 1801
                strategy._last_scan_ts = 1800
            else:
                strategy._hedge_manager.entry_halt_reason = "cycle_loss_budget"
            self.assertFalse(strategy.determine_executor_actions())
            self.assertTrue(strategy._risk_manager.trading_halted)

    def test_return_to_traded_pair_requires_cooldown(self):
        strategy = self.entry_strategy(PositionMode.ONEWAY)
        strategy._hedge_manager.pair_reentry_after[PAIR] = 20
        self.assertFalse(strategy.determine_executor_actions())
        strategy.current_timestamp = 20
        strategy._last_scan_ts = 19
        self.assertEqual(len(strategy.determine_executor_actions()), 1)

    def test_mode_requires_both_success_events_and_never_falls_back(self):
        hm, connectors, _ = setup()
        risk = RiskManager(hm.config, connectors, Mock())
        risk.apply_position_mode()
        self.assertFalse(risk.position_modes_ready())
        event = NS(position_mode=PositionMode.HEDGE)
        connectors["maker"].listeners[AccountEvent.PositionModeChangeSucceeded](event)
        self.assertFalse(risk.position_modes_ready())
        connectors["taker"].listeners[AccountEvent.PositionModeChangeSucceeded](event)
        self.assertTrue(risk.position_modes_ready())
        connectors["taker"].listeners[AccountEvent.PositionModeChangeFailed](NS(message="rejected"))
        self.assertFalse(risk.position_modes_ready())
        self.assertTrue(risk.trading_halted)
        self.assertEqual(connectors["taker"].requested_mode, PositionMode.HEDGE)

    def test_oneway_reservation_survives_missing_executor_and_nonflat_cache(self):
        hm, connectors, _ = setup(PositionMode.ONEWAY)
        strategy = Strategy.__new__(Strategy)
        strategy._terminal_order_events = {}
        strategy.config, strategy.connectors, strategy._hedge_manager = hm.config, connectors, hm
        strategy._oneway_reservations = {PAIR: "e1"}
        strategy._get_executors_for_pair = lambda pair: []
        self.assertTrue(strategy._oneway_pair_busy(PAIR))
        hm.completed_hedges.clear()
        for connector in connectors.values():
            connector.account_positions.clear()
        self.assertTrue(strategy._oneway_pair_busy(PAIR))
        hm.closed_executor_ids.add("e1")
        self.assertFalse(strategy._oneway_pair_busy(PAIR))

    def test_shutdown_executor_cannot_open_partial_hedge(self):
        executor = PerpExecutor.__new__(PerpExecutor)
        executor._strategy = NS(_is_stop_triggered=True)
        executor.place_taker_order = Mock()
        self.assertIsNone(executor._flush_partial_hedge(force=True))
        executor.place_taker_order.assert_not_called()


class AccountGateTests(unittest.IsolatedAsyncioTestCase):
    def strategy(self):
        class AccountConnector:
            private_connection_id = object()
            ready = True

            async def entry_account_clear(self, *args, **kwargs):
                return True

            def get_leverage(self, pair):
                return 1

            def is_leverage_confirmed(self, pair, leverage):
                return True

        strategy = Strategy.__new__(Strategy)
        strategy.config = NS(leverage=1, position_mode=PositionMode.ONEWAY, margin_mode="CROSS")
        strategy.clock = NS(tick_size=2)
        strategy.connectors = {"maker": AccountConnector(), "taker": AccountConnector()}
        strategy._entry_account_checks = {}
        strategy.logger = lambda: Mock()
        return strategy

    async def test_stable_candidate_consumes_confirmation_on_two_second_tick_once(self):
        strategy = self.strategy()
        with patch.dict(Strategy._pair_leverage_ready.__globals__, time=NS(monotonic=lambda: 10)):
            self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
        with patch.dict(Strategy._pair_leverage_ready.__globals__, time=NS(monotonic=lambda: 10.2)):
            await strategy._entry_account_checks[PAIR][2]
        with patch.dict(Strategy._pair_leverage_ready.__globals__, time=NS(monotonic=lambda: 12)):
            self.assertTrue(strategy._pair_leverage_ready(PAIR, ("BUY",)))
            self.assertFalse(strategy._entry_account_checks)
            self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
            await strategy._entry_account_checks[PAIR][2]

    async def test_expired_candidate_confirmation_is_not_reused(self):
        strategy = self.strategy()
        with patch.dict(Strategy._pair_leverage_ready.__globals__, time=NS(monotonic=lambda: 10)):
            self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
            await strategy._entry_account_checks[PAIR][2]
        with patch.dict(Strategy._pair_leverage_ready.__globals__, time=NS(monotonic=lambda: 24)):
            self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
            await strategy._entry_account_checks[PAIR][2]

    async def test_readiness_loss_cancels_pending_confirmation(self):
        strategy = self.strategy()
        self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
        task = strategy._entry_account_checks[PAIR][2]
        strategy.connectors["maker"].ready = False
        self.assertFalse(strategy._pair_leverage_ready(PAIR, ("BUY",)))
        self.assertFalse(strategy._entry_account_checks)
        await asyncio.gather(task, return_exceptions=True)


class SpreadRoutingTests(unittest.TestCase):
    def test_book_diagnostics_distinguishes_source_delay_application_delay_and_missing_metrics(self):
        engine = SpreadEngine.__new__(SpreadEngine)
        engine.config = NS(maker_connector="maker", taker_connector="taker", max_book_age_sec=2)
        maker_metrics = {PAIR: NS(last_applied_timestamp=99, last_applied_message_timestamp=990)}
        taker_metrics = {PAIR: NS(last_applied_timestamp=95, last_applied_message_timestamp=999)}
        engine.mdp = NS(connectors={
            "maker": NS(order_book_tracker=NS(metrics=NS(per_pair_metrics=maker_metrics))),
            "taker": NS(order_book_tracker=NS(metrics=NS(per_pair_metrics=taker_metrics))),
        })
        with patch.object(time, "perf_counter", return_value=100), patch.object(time, "time", return_value=1000):
            details = engine.book_diagnostics(PAIR)
            self.assertIn("maker[reason=EXCHANGE_AGE_EXCEEDED applied_age=1.000s exchange_age=10.000s", details)
            self.assertIn("taker[reason=LOCAL_AGE_EXCEEDED applied_age=5.000s exchange_age=1.000s", details)
            self.assertFalse(engine.books_fresh(PAIR))
            maker_metrics.clear()
            self.assertIn("maker[reason=NO_PAIR_METRICS+NO_APPLIED_UPDATE+NO_EXCHANGE_TIMESTAMP",
                          engine.book_diagnostics(PAIR))
            self.assertEqual(engine.book_age("maker", PAIR), float("inf"))
            maker_metrics[PAIR] = NS(last_applied_timestamp=99, last_applied_message_timestamp=1005)
            self.assertIn("maker[reason=INVALID_EXCHANGE_TIMESTAMP", engine.book_diagnostics(PAIR))
            self.assertEqual(engine.book_age("maker", PAIR), float("inf"))

    def engine(self):
        engine = SpreadEngine.__new__(SpreadEngine)
        manager, connectors, prices = setup()
        engine.config = manager.config
        engine.config.max_active_pairs = 2
        engine.config.max_ws_pairs = 3
        engine.config.min_spread_to_switch = D("0.001")
        engine.config.dynamic_resting_venue = True
        engine.config.auto_promote = True
        engine.ws_universe = ["OLD1", "OLD2"]
        engine.rest_universe = []
        engine.ws_replacements = {}
        engine.rest_promoted_pairs = set()
        engine.mdp = prices
        prices.connectors = connectors
        for connector in connectors.values():
            connector.account_fee_rates = lambda pair: (D("0.0004"), D("0.0005"), 0)
            connector.order_book_tracker = NS(metrics=NS(per_pair_metrics={PAIR: NS(
                last_applied_timestamp=time.perf_counter(), last_applied_message_timestamp=time.time())}))
        engine.min_eligible_raw_spread = lambda pair: D("0")
        engine._ranking_score = lambda pair, raw, tier: raw
        engine.spread_ranking = [(pair, D(str(score)), 0, 0, "WS")
                                 for pair, score in (("NEW1", .03), ("NEW2", .02), ("NEW3", .01),
                                                     ("OLD1", .001), ("OLD2", .002))]
        return engine

    def test_same_rotated_slot_is_never_reused_for_multiple_new_pairs(self):
        engine = self.engine()
        add, remove, subscriptions = engine.get_top_pairs({"OLD1", "OLD2"}, set(), {}, set(), 100)
        self.assertEqual(add, [])
        self.assertEqual(remove, ["OLD1"])
        self.assertFalse(subscriptions)

    def test_occupied_and_switching_pairs_retain_capacity(self):
        engine = self.engine()
        add, remove, _ = engine.get_top_pairs({"OLD1", "OLD2"}, {"OLD2"}, {}, set(), 100,
                                            occupied_pairs={"OLD1"})
        self.assertFalse(add)
        self.assertFalse(remove)

    def test_rest_promotion_reserves_capacity_and_never_promotes_entire_ranking(self):
        engine = self.engine()
        engine.spread_ranking = [(f"NEW{i}", D("0.03"), 0, 0, "REST") for i in range(20)]
        engine.rest_universe = [row[0] for row in engine.spread_ranking]
        add, _, subscriptions = engine.get_top_pairs(set(), set(), {}, set(), 100)
        self.assertFalse(add)
        self.assertEqual(len(subscriptions), 1)
        self.assertLessEqual(len(engine.ws_universe), 3)
        # At the cap the next promotion first schedules one idle-book replacement.
        _, _, subscriptions = engine.get_top_pairs(set(), set(), {}, set(), 101)
        self.assertLessEqual(len(subscriptions), 1)
        self.assertLessEqual(len(engine.ws_universe), 3)

    def test_fee_cost_includes_four_fills_and_three_reserves(self):
        engine = self.engine()
        self.assertEqual(engine.cost_pct(PAIR), D("0.0034"))
        engine.mdp.connectors["taker"].account_fee_rates = lambda pair: (D("0.0001"), D("0.0005"), 901)
        self.assertFalse(engine.cost_pct(PAIR).is_finite())

    def test_fresh_applied_update_accepts_unchanged_price_and_rejects_router_only_update(self):
        engine = self.engine()
        self.assertTrue(engine.books_fresh(PAIR))
        metrics = engine.mdp.connectors["maker"].order_book_tracker.metrics.per_pair_metrics[PAIR]
        metrics.last_applied_timestamp -= 3
        metrics.last_diff_timestamp = time.perf_counter()
        self.assertFalse(engine.books_fresh(PAIR))
        metrics.last_applied_timestamp = time.perf_counter()
        self.assertTrue(engine.books_fresh(PAIR))
        metrics.last_applied_message_timestamp = time.time() - 10
        self.assertFalse(engine.books_fresh(PAIR))


class ShutdownTests(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_cancels_existing_limit_then_closes_each_leg_once(self):
        await self.shutdown_case()

    async def test_shutdown_accounts_for_fill_winning_cancel_race(self):
        await self.shutdown_case(cancel_fill=True)

    async def test_shutdown_waits_for_already_pending_market_before_sending_residual(self):
        await self.shutdown_case(pending_market=True)

    async def test_shutdown_preserves_external_position_and_extra_size_on_same_pair(self):
        await self.shutdown_case(external=True)

    async def test_shutdown_waits_for_missing_cancel_fill_before_closing_managed_remainder(self):
        await self.shutdown_case(external=True, delayed_cancel=True)

    async def shutdown_case(self, cancel_fill=False, pending_market=False, external=False, delayed_cancel=False):
        hm, connectors, _ = setup(PositionMode.ONEWAY)
        hm.close_hedges_by_executable_pnl([], 0)
        maker, taker = connectors["maker"], connectors["taker"]
        if pending_market:
            fill(hm, maker, maker.sent[0].oid, "0.4", "100.2", "before-stop")
        hm.stopping = True
        strategy = Strategy.__new__(Strategy)
        strategy._terminal_order_events = {}
        strategy._hedge_manager, strategy.connectors = hm, connectors
        strategy.current_timestamp = 0
        old_executor = PerpExecutor.__new__(PerpExecutor)
        old_executor.is_closed = True
        old_executor.config = NS(id="old-settled")
        hm.closed_executor_ids.add("old-settled")
        old_executor._maker_orders = {"expired-from-native-cache": NS(is_done=False)}
        strategy.executor_orchestrator = NS(active_executors={"main": [old_executor]})
        strategy.update_executors_info = lambda: None
        strategy.get_all_executors = lambda: []
        strategy.logger = lambda: Mock()
        strategy._reconcile_native_order = AsyncMock(return_value=True)
        strategy._position_auditor = NS(snapshot_positions=lambda: {})
        clock = [0.0]
        actual = {"maker": D("0.6") if pending_market else D("1"), "taker": D("-1")}
        external_amount = D("0.6") if delayed_cancel else D("0.2")
        if external:
            actual["maker"] += external_amount
        delayed_fill = [False]

        async def reconcile(cn, order):
            if delayed_cancel and cn == "maker" and order.order_type == OrderType.LIMIT_MAKER:
                if not delayed_fill[0]:
                    self.assertEqual(len(maker.sent), 1)
                    return False
            return True

        strategy._reconcile_native_order = reconcile
        for connector in connectors.values():
            def cancel(pair, oid, conn=connector):
                conn.cancelled.append(oid)
                if delayed_cancel and conn.name == "maker" and not conn.orders[oid].is_done:
                    actual[conn.name] -= D("0.4")
                if cancel_fill and conn.name == "maker" and not conn.orders[oid].is_done:
                    fill(hm, conn, oid, "0.4", "100.2", "during-cancel")
                    actual[conn.name] -= D("0.4")
                conn.orders[oid].is_done = True
            connector.cancel = cancel

            async def refresh(conn=connector):
                conn.account_positions = ({PAIR: NS(trading_pair=PAIR, amount=actual[conn.name], entry_price=D("100"))}
                                          if actual[conn.name] else {})
                if external and conn.name == "maker":
                    conn.account_positions["ETH-USDT"] = NS(
                        trading_pair="ETH-USDT", amount=D("2"), entry_price=D("100"))
            connector._update_positions = refresh

        async def advance(seconds):
            clock[0] += seconds
            if delayed_cancel and not delayed_fill[0]:
                fill(hm, maker, maker.sent[0].oid, "0.4", "100.2", "delayed-cancel-fill")
                delayed_fill[0] = True
            for conn in connectors.values():
                for sent in conn.sent:
                    order = conn.orders[sent.oid]
                    if order.is_done or order.order_type != OrderType.MARKET:
                        continue
                    fill(hm, conn, sent.oid, str(sent.amount), "100.2" if conn.name == "maker" else "100.8",
                         sent.oid, terminal=True)
                    actual[conn.name] += sent.amount if sent.side == TradeType.BUY else -sent.amount
                    hm.record_close_complete(sent.oid, clock[0])
                    await conn._update_positions()

        namespace = Strategy._flatten_all_positions.__globals__
        before = {name: namespace.get(name) for name in ("asyncio", "time", "PerpXEMMExecutor",
                  "FLATTEN_MAX_ROUNDS", "FLATTEN_ROUND_TIMEOUT_S", "FLATTEN_POLL_INTERVAL_S")}
        namespace.update(asyncio=NS(sleep=advance), time=NS(monotonic=lambda: clock[0]),
                         PerpXEMMExecutor=PerpExecutor, FLATTEN_MAX_ROUNDS=3,
                         FLATTEN_ROUND_TIMEOUT_S=3, FLATTEN_POLL_INTERVAL_S=1)
        try:
            await strategy._flatten_all_positions()
        finally:
            namespace.update(before)
        self.assertEqual(actual, {"maker": external_amount if external else D("0"), "taker": D("0")})
        if external:
            self.assertEqual(D("2"), maker.account_positions["ETH-USDT"].amount)
        self.assertEqual(len(maker.sent), 2)  # original limit + one market close
        self.assertEqual(len(taker.sent), 2 if pending_market else 1)
        self.assertEqual(hm.realized_hedge_count, 1)
        if delayed_cancel:
            self.assertEqual(D("0.6"), maker.sent[-1].amount)
        expected = D("0.241024") if cancel_fill or pending_market or delayed_cancel else D("0.22900")
        self.assertEqual(hm.realized_pnl_quote_total, expected)


class DiscoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        spec = importlib.util.spec_from_file_location("v4_test_package.discovery", V4 / "discovery.py")
        self.discovery = importlib.util.module_from_spec(spec)
        with patch.dict(sys.modules, {"v4_test_package": ModuleType("v4_test_package"),
                                      "v4_test_package.execution_math": MATH}):
            spec.loader.exec_module(self.discovery)

    async def test_gate_pair_discovery_excludes_inactive_and_non_usdt_contracts(self):
        contracts = [dict(name="BTC_USDT", type="direct", in_delisting=False, status="trading"),
                     dict(name="1000PEPE_USDT"), dict(name="OLD_USDT", in_delisting=True),
                     dict(name="NEW_USDT", status="prelaunch"), dict(name="BTC_USD", type="inverse"),
                     dict(name="WRONG_USDT", type="inverse"), dict(name="BAD_EXTRA_USDT"), None]
        with patch.object(self.discovery, "_aiohttp_get_json", new=AsyncMock(return_value=contracts)) as fetch:
            pairs = await self.discovery._async_fetch_exchange_pairs("gate_io_perpetual", object())
        self.assertEqual(pairs, {"BTC-USDT", "1000PEPE-USDT"})
        self.assertTrue(fetch.call_args.args[1].endswith("/futures/usdt/contracts"))
        for response in (None, {"label": "ERROR"}, []):
            with patch.object(self.discovery, "_aiohttp_get_json", new=AsyncMock(return_value=response)):
                self.assertFalse(await self.discovery._async_fetch_exchange_pairs("gate_io_perpetual", object()))

    async def test_gate_prescan_uses_quote_volume_and_works_on_either_leg(self):
        tickers = [dict(contract="BTC_USDT", highest_bid="100", lowest_ask="101",
                        volume_24h_quote="2000", volume_24h="999999")]
        with patch.object(self.discovery, "_aiohttp_get_json", new=AsyncMock(return_value=tickers)), \
                patch.object(self.discovery, "_async_fetch_binance_tickers",
                             new=AsyncMock(return_value={"BTC-USDT": (102, 103, 4000)})):
            for maker, taker in (("gate_io_perpetual", "binance_perpetual"),
                                 ("binance_perpetual", "gate_io_perpetual")):
                rank, volumes = await self.discovery._async_prescan_spreads_and_volumes(
                    object(), maker, taker, {"BTC-USDT"})
                self.assertEqual(rank[0][0], "BTC-USDT")
                self.assertGreater(rank[0][1], 0)
                self.assertEqual(volumes, {"BTC-USDT": 3000})

    async def test_gate_rest_cache_preserves_decimals_and_connector_symbol_mapping(self):
        tickers = [dict(contract="BTC_USDT", highest_bid="100.1234567890123456789",
                        lowest_ask="101", volume_24h_quote="2000"),
                   dict(contract="ETH_USDT", highest_bid="10", lowest_ask="11"),
                   dict(contract="BAD_USDT", highest_bid="NaN", lowest_ask="1"),
                   dict(contract="CROSS_USDT", highest_bid="2", lowest_ask="1"),
                   dict(contract="ZERO_USDT", highest_bid="0", lowest_ask="1")]
        fetch = AsyncMock(return_value=tickers)
        scanner_class = production_class("rest_scanner.py", "RestScanner", _aiohttp_get_json=fetch,
                                         parse_gate_perp_tickers=self.discovery.parse_gate_perp_tickers)
        connector = NS(exchange_symbol_associated_to_pair=AsyncMock(side_effect=lambda p: p.replace("-", "_")))
        symbol_map = {}
        scanner = scanner_class(NS(), {"gate_io_perpetual": connector}, Mock(), symbol_map)
        scanner.rest_session = object()
        result = await scanner._fetch_exchange_tickers(
            "gate_io_perpetual", ["BTC-USDT", "BAD-USDT", "CROSS-USDT", "ZERO-USDT"])
        self.assertEqual(result, {"BTC_USDT": (D("100.1234567890123456789"), D("101"))})
        self.assertEqual(symbol_map[("gate_io_perpetual", "BTC-USDT")], "BTC_USDT")
        self.assertTrue(fetch.call_args.args[1].endswith("/futures/usdt/tickers"))

    async def test_lighter_prescan_maps_native_pairs_and_converts_quotes_in_either_role(self):
        market = NS(exchange_symbol="TEST", raw_info={})
        with patch.object(self.discovery, "_async_fetch_lighter_markets",
                          new=AsyncMock(return_value={LIGHTER_PAIR: market})), \
                patch.object(self.discovery, "fetch_lighter_tickers",
                             new=AsyncMock(return_value={"TEST": (D("100"), D("101"), D("4000"))})), \
                patch.object(self.discovery, "_async_fetch_bybit_tickers",
                             new=AsyncMock(return_value={PAIR: (98, 98.98, 4000)})), \
                patch("hummingbot.core.rate_oracle.rate_oracle.RateOracle.get_instance",
                      return_value=NS(get_fresh_pair_rate=lambda pair, age: D("0.98"))):
            self.assertEqual(await self.discovery._async_fetch_exchange_pairs(LIGHTER, object()), {PAIR})
            for maker, taker in ((LIGHTER, "bybit_perpetual"), ("bybit_perpetual", LIGHTER)):
                spreads, volumes = await self.discovery._async_prescan_spreads_and_volumes(object(), maker, taker, {PAIR})
                self.assertEqual(spreads, [])
                self.assertEqual(volumes, {PAIR: 3960.0})

    async def test_lighter_second_tier_uses_native_market_and_symbol(self):
        market = NS(exchange_symbol="TEST", market_id=1)
        fetch = AsyncMock(return_value={"TEST": (D("100"), D("101"), D("4000"))})
        scanner_class = production_class("rest_scanner.py", "RestScanner", fetch_lighter_tickers=fetch)
        connector = NS(market_info_for_trading_pair=Mock(return_value=market))
        scanner = scanner_class(NS(), {LIGHTER: connector}, Mock(), {})
        self.assertEqual(await scanner._fetch_exchange_tickers(LIGHTER, [PAIR]), {"TEST": (D("100"), D("101"))})
        connector.market_info_for_trading_pair.assert_called_once_with(LIGHTER_PAIR)
        fetch.assert_awaited_once_with(LIGHTER, [market])
        self.assertEqual(scanner.symbol_map, {(LIGHTER, PAIR): "TEST"})


class LighterConnectorTests(unittest.IsolatedAsyncioTestCase):
    async def test_market_metadata_uses_native_rest_assistant_and_limit(self):
        rest = NS(execute_request=AsyncMock(return_value={"code": 200, "order_books": []}))
        factory = AsyncMock()
        factory.__aenter__.return_value = NS(get_rest_assistant=AsyncMock(return_value=rest))
        constants = NS(ORDER_BOOK_DETAILS_PATH_URL="/api/v1/orderBookDetails", DOMAIN=LIGHTER)
        source = production_class(
            LIGHTER_SOURCE / "lighter_perpetual_api_order_book_data_source.py",
            "LighterPerpetualAPIOrderBookDataSource",
            web_utils=NS(build_api_factory=lambda: factory, public_rest_url=lambda path, domain: domain + path),
            PerpetualAPIOrderBookDataSource=object, CONSTANTS=constants, RESTMethod=NS(GET="GET"))
        self.assertEqual({"code": 200, "order_books": []}, await source.market_metadata_snapshot(LIGHTER))
        self.assertEqual(constants.ORDER_BOOK_DETAILS_PATH_URL,
                         rest.execute_request.await_args.kwargs["throttler_limit_id"])
        rest.execute_request.return_value = {"code": 503}
        with self.assertRaises(IOError):
            await source.market_metadata_snapshot(LIGHTER)

    async def test_market_stats_snapshot_matches_market_ids_across_frames(self):
        async def messages():
            yield NS(data={"type": "ping"})
            for market_id in (2, 3, 1):
                yield NS(data={"channel": "market_stats:all", "market_stats": {str(market_id): {"market_id": market_id}}})

        ws = NS(connect=AsyncMock(), send=AsyncMock(), disconnect=AsyncMock(), iter_messages=messages)
        factory = AsyncMock()
        factory.__aenter__.return_value = NS(get_ws_assistant=AsyncMock(return_value=ws))
        web_utils = NS(build_api_factory=lambda: factory, wss_url=lambda domain: domain)
        data_source = production_class(LIGHTER_SOURCE / "lighter_perpetual_api_order_book_data_source.py",
                                       "LighterPerpetualAPIOrderBookDataSource", web_utils=web_utils,
                                       WSJSONRequest=NS, PerpetualAPIOrderBookDataSource=object, CONSTANTS=NS(DOMAIN=LIGHTER))
        rows = await data_source.market_stats_snapshot(LIGHTER, {1, 2})
        self.assertEqual(rows, {1: {"market_id": 1}, 2: {"market_id": 2}})
        self.assertEqual([call.args[0].payload for call in ws.send.await_args_list],
                         [{"type": "subscribe", "channel": "market_stats/all"}, {"type": "pong"}])
        ws.disconnect.assert_awaited_once()


    async def test_entry_snapshot_requires_sign_and_invalidates_incomplete_settings(self):
        constants = NS(DOMAIN=LIGHTER, ACCOUNT_ACTIVE_ORDERS_PATH_URL="/active", BALANCE_PATH_URL="/account", ACCOUNT_LOOKUP_BY_INDEX="index",
                       MARKET_ORDER_SLIPPAGE=D("0.05"))
        cls = production_class(LIGHTER_SOURCE / "lighter_perpetual_derivative.py", "LighterPerpetualDerivative",
                               CONSTANTS=constants, s_decimal_NaN=D("NaN"),
                               PerpetualDerivativePyBase=object, web_utils=NS(), safe_gather=asyncio.gather,
                               extract_account_snapshot=lambda data, **kwargs: data["accounts"][0])
        exchange = cls.__new__(cls)
        exchange._account_index = 10
        exchange._markets_by_trading_pair = {LIGHTER_PAIR: NS(market_id=1)}
        exchange._ensure_account_ready = AsyncMock()
        row = {"market_id": 1, "position": "0.4", "sign": 1,
               "margin_mode": 0, "initial_margin_fraction": "20.00"}
        cases = [
            ({"positions": [row]}, D("0.4"), True),
            ({"positions": [{**row, "sign": -1}]}, D("-0.4"), True),
            ({"positions": [{**row, "position": "0"}]}, D("0"), True),
            ({"positions": [{k: v for k, v in {**row, "position": "0"}.items() if k != "sign"}]}, D("0"), True),
            ({"positions": []}, D("0"), False),
            ({}, D("0"), False),
            ({"positions": None}, D("0"), False),
        ]
        for field in ("sign", "market_id", "position", "margin_mode", "initial_margin_fraction"):
            cases.append(({"positions": [{k: v for k, v in row.items() if k != field}]}, D("0.4"), False))
        for field in ("market_id", "position", "sign", "margin_mode", "initial_margin_fraction"):
            cases.append(({"positions": [{**row, field: None}]}, D("0.4"), False))
        for fields in ({"sign": 0}, {"sign": 2}, {"sign": 1.5}, {"position": "NaN"},
                       {"position": "-0.4"}, {"margin_mode": 0.5}, {"initial_margin_fraction": "NaN"}):
            cases.append(({"positions": [{**row, **fields}]}, D("0.4"), False))
        for account, expected, valid in cases:
            with self.subTest(account=account, expected=expected):
                exchange._leverage_confirmations = {LIGHTER_PAIR: ("session", 5)}
                exchange._api_get = AsyncMock(side_effect=[
                    {"code": 200, "orders": []}, {"accounts": [{"index": 10, **account}]}])
                self.assertEqual(valid, await exchange.entry_account_clear(
                    LIGHTER_PAIR, PositionMode.ONEWAY, "CROSS", 5, expected_amount=expected))
                self.assertEqual(valid, LIGHTER_PAIR in exchange._leverage_confirmations)
        exchange._leverage_confirmations = {LIGHTER_PAIR: ("session", 5)}
        exchange._api_get = AsyncMock(side_effect=IOError("offline"))
        with self.assertRaises(IOError):
            await exchange.entry_account_clear(LIGHTER_PAIR, PositionMode.ONEWAY, "CROSS", 5)
        self.assertNotIn(LIGHTER_PAIR, exchange._leverage_confirmations)

    async def test_account_fee_rates_use_authenticated_ticks(self):
        constants = NS(DOMAIN=LIGHTER, ACCOUNT_LIMITS_PATH_URL="/api/v1/accountLimits",
                       MARKET_ORDER_SLIPPAGE=D("0.05"))
        cls = production_class(LIGHTER_SOURCE / "lighter_perpetual_derivative.py", "LighterPerpetualDerivative",
                               CONSTANTS=constants, s_decimal_NaN=D("NaN"),
                               PerpetualDerivativePyBase=object, web_utils=NS())
        # The native constructor needs the compiled tracker and signer. The fee path uses the API contract directly.
        native = NS(is_trading_required=True, _account_index=10, _account_fee_cache=None,
                    _markets_by_trading_pair={LIGHTER_PAIR: NS()}, _ensure_account_ready=AsyncMock(),
                    _api_get=AsyncMock(return_value={"code": 200, "current_maker_fee_tick": 40,
                                                    "current_taker_fee_tick": 280}))
        await cls._update_trading_fees(native)
        self.assertEqual(cls.account_fee_rates(native, LIGHTER_PAIR)[:2], (D("0.00004"), D("0.00028")))
        native._api_get.assert_awaited_once_with(path_url=constants.ACCOUNT_LIMITS_PATH_URL,
                                               params={"account_index": 10}, is_auth_required=True)


if __name__ == "__main__":
    unittest.main()
