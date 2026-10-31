"""Unit tests for the PerpMMGuarded strategy and PMMisterGuarded profile."""

from __future__ import annotations

import sys
import ast
import asyncio
import importlib.util
import json
import logging
import threading
import time
import uuid
from dataclasses import replace
from types import SimpleNamespace
from functools import lru_cache
from decimal import ROUND_CEILING, ROUND_FLOOR
from decimal import Decimal
from pathlib import Path

import yaml
import pytest

from hummingbot.core.data_type.common import OrderType, PositionAction, PositionMode, PositionSide, PriceType, TradeType

REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.perp_mm_guarded.config import (
    AncientFinchCoreConfig,
    BasisMode,
    ExecutionState,
    GridDirection,
    MarketRegime,
    MediumPositionPolicy,
)
from scripts.perp_mm_guarded.data_guard import DataGuardState
from scripts.perp_mm_guarded.inventory_guard import (
    InventoryGuard,
    InventoryLot,
    InventorySide,
)
from scripts.perp_mm_guarded.state_machine import (
    AncientFinchStateMachine,
    TransitionContext,
)
from scripts.perp_mm_guarded.net_position_guard import (
    GuardContext, NetPositionGuard, OrderSide, OrderIntent, ReservationState, OrderReservation,
)
from scripts.perp_mm_guarded.strategy_ledger import StrategyLedger, LedgerSide
from scripts.perp_mm_guarded.state_store import AtomicStateStore, RecoveryMode, payload_hash
from scripts.perp_mm_guarded.risk_manager import RiskManager, risk_day_identifier, emergency_close_slippage_ok
from scripts.perp_mm_guarded.regime_engine import RegimeEngine
from scripts.perp_mm_guarded.trend_engine import TrendEngine
from scripts.perp_mm_guarded.data_guard import DataQualityGuard
from scripts.perp_mm_guarded.markout_tracker import FillSide, MarkoutTracker


def _ctx(regime: MarketRegime, trend: GridDirection | None = GridDirection.LONG, ts: int = 1000) -> TransitionContext:
    return TransitionContext(
        market_timestamp=Decimal(ts),
        market_regime=regime,
        data_state=DataGuardState.HEALTHY,
        confirmed_trend=trend,
        actual_signed_position_base=Decimal("0"),
    )


def test_bitfinex_zero_fee_core_config_validates():
    cfg = AncientFinchCoreConfig(
        execution_connector="bitfinex_perpetual",
        execution_trading_pair="BTC-USTF0",
        candles_connector="binance_perpetual",
        candles_trading_pair="BTC-USDT",
        basis_mode=BasisMode.ABSOLUTE_MATCHED_PERP,
        enable_high_grid=False,
        pmm_continuous_quoting=True,
        medium_position_policy=MediumPositionPolicy.HOLD,
        expected_open_fee_rate_override=Decimal("0"),
        expected_close_fee_rate_override=Decimal("0"),
        execution_edge_buffer=Decimal("0.0002"),
        min_exit_edge=Decimal("0.0001"),
        leverage=3,
    )
    assert cfg.execution_connector == "bitfinex_perpetual"
    assert cfg.enable_high_grid is False
    assert cfg.pmm_continuous_quoting is True
    assert cfg.expected_open_fee_rate_override == Decimal("0")
    assert cfg.expected_close_fee_rate_override == Decimal("0")


def test_state_machine_disables_high_grid_when_flag_is_false():
    cfg = AncientFinchCoreConfig(
        enable_high_grid=False,
        pmm_continuous_quoting=False,
    )
    sm = AncientFinchStateMachine(cfg, initial_state=ExecutionState.HIGH_SAFE)
    decision = sm.decide(_ctx(MarketRegime.HIGH, GridDirection.LONG, ts=100))
    assert decision.execution_state == ExecutionState.HIGH_SAFE
    assert decision.reason_code == "HIGH_GRID_DISABLED"


def test_state_machine_continuous_pmm_stays_in_low_pmm_across_regimes():
    cfg = AncientFinchCoreConfig(
        enable_high_grid=False,
        pmm_continuous_quoting=True,
    )
    sm = AncientFinchStateMachine(cfg, initial_state=ExecutionState.LOW_PMM)
    for regime, expected_reason in (
        (MarketRegime.LOW, "REGIME_LOW"),
        (MarketRegime.MEDIUM, "REGIME_MEDIUM_PMM"),
        (MarketRegime.HIGH, "REGIME_HIGH_PMM"),
    ):
        decision = sm.decide(_ctx(regime, GridDirection.SHORT, ts=200))
        assert decision.execution_state == ExecutionState.LOW_PMM
        assert decision.reason_code == expected_reason
        assert decision.cancel_entries is False


def test_zero_fee_economic_breakeven_with_min_exit_edge_is_profitable():
    guard = InventoryGuard()
    lot = InventoryLot(
        lot_id="fill-1",
        side=InventorySide.LONG,
        amount_base=Decimal("10"),
        cost_basis=Decimal("100"),
        entry_fees_quote=Decimal("0"),
        funding_pnl_quote=Decimal("0"),
    )
    guard.adopt([lot], actual_signed_position_base=Decimal("10"), epsilon=Decimal("1e-12"))
    min_exit_edge = Decimal("0.0001")
    close_fee = Decimal("0")
    breakeven_with_edge = guard.economic_breakeven(close_fee + min_exit_edge)
    assert breakeven_with_edge is not None
    assert breakeven_with_edge > Decimal("100")
    assert guard.profitable_reduction(
        requested_base=Decimal("10"),
        execution_price=breakeven_with_edge,
        expected_exit_fee_rate=close_fee,
        min_exit_edge=min_exit_edge,
    )

    short_guard = InventoryGuard()
    short_lot = InventoryLot(
        lot_id="fill-2",
        side=InventorySide.SHORT,
        amount_base=Decimal("10"),
        cost_basis=Decimal("100"),
        entry_fees_quote=Decimal("0"),
        funding_pnl_quote=Decimal("0"),
    )
    short_guard.adopt([short_lot], actual_signed_position_base=Decimal("-10"), epsilon=Decimal("1e-12"))
    short_breakeven = short_guard.economic_breakeven(close_fee + min_exit_edge)
    assert short_breakeven is not None
    assert short_breakeven < Decimal("100")
    assert short_guard.profitable_reduction(
        requested_base=Decimal("10"),
        execution_price=short_breakeven,
        expected_exit_fee_rate=close_fee,
        min_exit_edge=min_exit_edge,
    )


def test_standalone_perp_mm_guarded_package_defaults_and_yaml():
    cfg = AncientFinchCoreConfig()
    assert cfg.strategy_id == "perp_mm_guarded"
    assert cfg.execution_connector == "binance_perpetual"
    assert cfg.execution_trading_pair == "BTC-USDT"
    assert cfg.enable_high_grid is False
    assert cfg.pmm_continuous_quoting is True
    assert cfg.expected_open_fee_rate_override == Decimal("0.0002")
    assert cfg.expected_close_fee_rate_override == Decimal("0.0005")

    yml_path = REPO_ROOT / "conf" / "scripts" / "conf_perp_mm_guarded.yml"
    raw = yaml.safe_load(yml_path.read_text(encoding="utf-8"))
    runtime_only = {
        "script_file_name",
        "controllers_config",
        "pmm_controller_id",
        "grid_controller_id",
        "state_path",
        "shadow_mode",
        "account_equity_source",
    }
    core_kwargs = {k: v for k, v in raw.items() if k not in runtime_only}
    loaded = AncientFinchCoreConfig(**core_kwargs)
    assert loaded.strategy_id == "perp_mm_guarded"
    assert loaded.execution_connector == "binance_perpetual"


def _context(position=Decimal("0")):
    return GuardContext(
        market_key="binance_perpetual:BTC-USDT", execution_state="LOW_PMM", risk_policy_id="LOW_PMM_SIGNED",
        capacity_domain="PMM_SIGNED", actual_signed_position_base=position, risk_valuation_price=Decimal("100"),
        total_allocation_quote=Decimal("10000"), min_position_pct=Decimal("-0.35"),
        max_position_pct=Decimal("0.35"), max_abs_position_pct=Decimal("0.35"),
        grid_total_exposure_limit_quote=Decimal("10000"), max_strategy_exposure_quote=Decimal("10000"),
    )


def _reserve(guard, context, side, amount="1"):
    return guard.reserve(context=context, side=side, requested_base=Decimal(amount),
                         amount_increment=Decimal("0.001"), now=Decimal("1"))


@pytest.mark.parametrize("first_side,position,new_side", [
    (OrderSide.SELL, Decimal("1"), OrderSide.SELL),
    (OrderSide.BUY, Decimal("-1"), OrderSide.BUY),
])
def test_cancel_pending_accumulation_occupies_reduction_capacity(first_side, position, new_side):
    guard = NetPositionGuard()
    old = _reserve(guard, _context(), first_side).reservation
    guard.bind_order(old.reservation_id, "old")
    invalid = guard.invalidate_unsafe(_context(position), Decimal("2"))
    assert old in invalid
    assert old.intent == OrderIntent.ACCUMULATION
    assert old.lifecycle_state == ReservationState.CANCEL_PENDING
    assert guard.available_reduction_base(market_key=_context().market_key, side=new_side,
                                         actual_signed_position_base=position) == 0
    assert _reserve(guard, _context(position), new_side).final_amount_base == 0
    guard.mark_terminal(old.reservation_id, "cancelled")
    assert _reserve(guard, _context(position), new_side).final_amount_base == 1


def test_fill_is_idempotent_and_partial_fill_retains_capacity():
    guard = NetPositionGuard()
    reservation = _reserve(guard, _context(Decimal("2")), OrderSide.SELL, "2").reservation
    guard.apply_fill(reservation.reservation_id, "fill", Decimal("0.5"))
    guard.apply_fill(reservation.reservation_id, "fill", Decimal("0.5"))
    assert reservation.remaining_base == Decimal("1.5")
    guard.request_cancel(reservation.reservation_id)
    assert guard.available_reduction_base(market_key=_context().market_key, side=OrderSide.SELL,
                                         actual_signed_position_base=Decimal("1.5")) == 0


@pytest.mark.parametrize("side,prices", [
    (InventorySide.LONG, ("120", "80")), (InventorySide.SHORT, ("80", "120")),
])
def test_breakeven_uses_requested_fifo_quantity(side, prices):
    guard = InventoryGuard()
    guard.adopt([
        InventoryLot("older", side, Decimal("1"), Decimal(prices[0]), Decimal("0.10")),
        InventoryLot("newer", side, Decimal("1"), Decimal(prices[1])),
    ], side.sign * 2, Decimal("1e-12"))
    partial = guard.economic_breakeven(Decimal("0.0006"), requested_base=Decimal("0.5"))
    full = guard.economic_breakeven(Decimal("0.0006"))
    assert (partial > full) if side == InventorySide.LONG else (partial < full)
    assert guard.profitable_reduction(Decimal("0.5"), partial, Decimal("0.0005"), Decimal("0.0001"))


def _financial_state():
    cfg = AncientFinchCoreConfig()
    ledger = StrategyLedger(Decimal("10000"))
    ledger.realized_trading_pnl_quote = Decimal("-250")
    ledger.strategy_equity_high_watermark = Decimal("11000")
    ledger.start_of_day_strategy_equity_quote = Decimal("10000")
    sm = AncientFinchStateMachine(cfg, initial_state=ExecutionState.HALT)
    sm.halt_reason = "DAILY_LOSS"
    return {
        "financial_identity": {"strategy_id": "perp_mm_guarded", "connector": "binance_perpetual",
                               "trading_pair": "BTC-USDT"},
        "strategy_ledger": ledger.to_dict(), "risk_manager": RiskManager(cfg).to_dict(),
        "state_machine": sm.to_dict(), "order_reservations": [], "timestamp": "10",
        "float_metadata": 1.25,
    }


def test_changed_config_retains_financial_checkpoint_and_rejects_other_market(tmp_path):
    store = AtomicStateStore(tmp_path / "state.json")
    state = _financial_state()
    store.save(state, "old-spread")
    recovery = store.load_for_recovery("new-spread", state["financial_identity"])
    assert recovery.mode == RecoveryMode.FINANCIAL_CHECKPOINT
    assert recovery.state["strategy_ledger"]["realized_trading_pnl_quote"] == "-250"
    assert recovery.state["state_machine"]["halt_reason"] == "DAILY_LOSS"
    other = dict(state["financial_identity"], trading_pair="ETH-USDT")
    assert store.load_for_recovery("new-spread", other).reason_code == "FINANCIAL_IDENTITY_MISMATCH"
    assert store.path.read_text()  # no destructive cold initialization


def test_corrupt_snapshot_cannot_restore_finances(tmp_path):
    store = AtomicStateStore(tmp_path / "state.json")
    store.save(_financial_state(), "config")
    damaged = json.loads(store.path.read_text())
    damaged["strategy_ledger"]["realized_trading_pnl_quote"] = "0"
    store.path.write_text(json.dumps(damaged))
    assert store.load_for_recovery("config").reason_code == "SNAPSHOT_HASH_MISMATCH"


def test_schema_three_checkpoint_can_rewarm_without_losing_finances(tmp_path):
    store = AtomicStateStore(tmp_path / "state.json")
    store.save(_financial_state(), "config")
    old = json.loads(store.path.read_text())
    old["schema_version"] = 3
    old.pop("financial_identity")
    old.pop("snapshot_hash")
    old["snapshot_hash"] = payload_hash(old)
    store.path.write_text(json.dumps(old))
    result = store.load_for_recovery("config", _financial_state()["financial_identity"])
    assert result.mode == RecoveryMode.FINANCIAL_CHECKPOINT
    assert result.state["strategy_ledger"]["strategy_equity_high_watermark"] == "11000"
    assert store.load_for_recovery("other", _financial_state()["financial_identity"]).reason_code == "LEGACY_IDENTITY_UNVERIFIABLE"


def test_disk_writer_is_nonblocking_ordered_and_flushes_latest(tmp_path):
    async def scenario():
        store = AtomicStateStore(tmp_path / "state.json")
        save = store.save
        entered, release = threading.Event(), threading.Event()

        def slow_save(state, digest):
            entered.set()
            assert release.wait(5)
            save(state, digest)

        store.save = slow_save
        first = store.submit({"version": 1}, "config")
        try:
            for _ in range(100):
                if entered.is_set():
                    break
                await asyncio.sleep(0.005)
            assert entered.is_set() and not first.done()
            second = store.submit({"version": 2}, "config")
            third = store.submit({"version": 3}, "config")
            await asyncio.sleep(0)  # event loop continues while fsync worker is blocked
        finally:
            release.set()
        await asyncio.gather(first, second, third)
        await store.flush()
        assert json.loads(store.path.read_text())["version"] == 3

    asyncio.run(scenario())


def test_disk_failure_fails_all_durable_acknowledgements(tmp_path):
    async def scenario():
        store = AtomicStateStore(tmp_path / "state.json")

        def fail(*_):
            raise OSError("disk full")

        store.save = fail
        future = store.submit({}, "config")
        with pytest.raises(OSError, match="disk full"):
            await future
        assert store.error is not None
        with pytest.raises(Exception, match="disk full"):
            await store.flush()

    asyncio.run(scenario())


def _source_class(path, class_name, namespace, base=None):
    """Run the actual Python methods without importing unavailable Cython extensions.

    This is unit isolation, not a substitute for the compiled loader test below.
    """
    tree = ast.parse((REPO_ROOT / path).read_text(encoding="utf-8"))
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == class_name)
    if base is not None:
        namespace["_UnitBase"] = base
        cls.bases = [ast.Name(id="_UnitBase", ctx=ast.Load())]
    module = ast.Module(body=[ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0), cls],
                        type_ignores=[])
    exec(compile(ast.fix_missing_locations(module), str(path), "exec"), namespace)
    return namespace[class_name]


class _NativeOrderBoundary:
    def buy(self, *args):
        self.sent.append((OrderSide.BUY, args))
        return f"buy-{len(self.sent)}"

    def sell(self, *args):
        self.sent.append((OrderSide.SELL, args))
        return f"sell-{len(self.sent)}"

    def cancel(self, *args):
        self.cancelled.append(args)


def _supervisor(tmp_path, position=Decimal("0"), shadow=False):
    namespace = dict(globals(), ZERO=Decimal("0"), _LOG=logging.getLogger("guarded-unit"),
                     StrategyV2Base=_NativeOrderBoundary, uuid=uuid, ROUND_CEILING=ROUND_CEILING,
                     OrderReservation=OrderReservation, risk_day_identifier=risk_day_identifier,
                     emergency_close_slippage_ok=emergency_close_slippage_ok, RegimeEngine=RegimeEngine,
                     TrendEngine=TrendEngine, DataQualityGuard=DataQualityGuard, MarkoutTracker=MarkoutTracker,
                     FillSide=FillSide, TradeType=TradeType)
    pending = _source_class("hummingbot/strategy_v2/executors/executor_base.py", "OrderSubmissionPending", namespace)
    cls = _source_class("scripts/perp_mm_guarded/main.py", "AncientFinchV2", namespace,
                        base=_NativeOrderBoundary)
    strategy = cls.__new__(cls)
    cfg = AncientFinchCoreConfig()
    strategy.config = SimpleNamespace(**cfg.model_dump(), shadow_mode=shadow,
                                      pmm_controller_id="pmm_mister_guarded", grid_controller_id="perp_mm_grid",
                                      account_equity_source="BINANCE_MARGIN_BALANCE")
    strategy.current_timestamp = 10.0
    strategy._placement_lock = threading.RLock()
    strategy._store = AtomicStateStore(tmp_path / "state.json")
    strategy._config_hash = "config"
    strategy._financial_identity = _financial_state()["financial_identity"]
    strategy._recovery_blocked = False
    strategy._prepared_orders = {}
    strategy._pending_fees = {}
    strategy._recovered_unbound_ids = set()
    strategy._reservations_reconciled = strategy._ledger_reconciled = True
    strategy._last_persist_future = None
    strategy._last_execution_mid = Decimal("100")
    strategy._last_closed_candles = None
    strategy._last_trend = None
    strategy._reset_neutralization()
    strategy.ledger = StrategyLedger(Decimal("10000"))
    if position:
        strategy.ledger.record_fill(fill_id="entry", side=LedgerSide.BUY if position > 0 else LedgerSide.SELL,
                                    amount_base=abs(position), price=Decimal("100.0001"), fee_quote=Decimal("0"))
    strategy.inventory_guard = InventoryGuard()
    strategy.state_machine = AncientFinchStateMachine(cfg, initial_state=ExecutionState.LOW_PMM)
    strategy.sent, strategy.cancelled = [], []
    rule = SimpleNamespace(min_base_amount_increment=Decimal("0.001"), min_order_size=Decimal("0.001"),
                           min_notional_size=Decimal("1"), min_order_value=Decimal("1"))
    connector = SimpleNamespace(
        position=position, trading_rules={"BTC-USDT": rule}, account_risk_snapshot_age=0,
        account_margin_ratio=Decimal("0.01"), margin_call_active=False,
        get_price=lambda pair, is_buy: Decimal("100.1"),
        quantize_order_amount=lambda pair, value: (value / Decimal("0.001")).to_integral_value(rounding=ROUND_FLOOR) * Decimal("0.001"),
        quantize_order_price=lambda pair, value: (value / Decimal("0.01")).to_integral_value(rounding=ROUND_FLOOR) * Decimal("0.01"),
        get_order_price_quantum=lambda pair, value: Decimal("0.01"),
    )
    strategy.connectors = {"binance_perpetual": connector}
    strategy._actual_signed_position = lambda con: con.position
    strategy._execution_mid = lambda con: Decimal("100")
    strategy._risk_valuation_price = lambda *args: Decimal("101")
    strategy._guard_context = lambda actual, valuation: replace(_context(actual), risk_valuation_price=valuation)

    def persist(*_):
        strategy._last_persist_future = strategy._store.submit(
            {"order_reservations": strategy.net_guard.export_state()}, "config"
        )

    strategy._persist_state = persist
    strategy.net_guard = NetPositionGuard(persist=persist)
    return strategy, connector, pending


@pytest.mark.parametrize("position", [Decimal("1"), Decimal("-1")])
def test_shadow_blocks_direct_orders_neutralization_cancels_and_account_settings(tmp_path, position):
    strategy, connector, _ = _supervisor(tmp_path, position, shadow=True)
    connector.enable_account_risk_telemetry = lambda: None
    connector.set_position_mode = lambda *_: pytest.fail("shadow changed position mode")
    connector.set_leverage = lambda *_: pytest.fail("shadow changed leverage")
    strategy.apply_initial_setting()
    strategy._neutralize(position)
    strategy.cancel("binance_perpetual", "BTC-USDT", "existing")
    with pytest.raises(RuntimeError, match="shadow_mode"):
        strategy.buy("binance_perpetual", "BTC-USDT", Decimal("1"), OrderType.LIMIT_MAKER, Decimal("99"))
    assert not strategy.sent and not strategy.cancelled and not strategy.net_guard.active_reservations


@pytest.mark.parametrize("position,side,raw_price", [
    (Decimal("1"), OrderSide.SELL, Decimal("100")),
    (Decimal("-1"), OrderSide.BUY, Decimal("101")),
])
def test_gateway_sends_only_after_durable_reserve_at_profitable_quantized_price(tmp_path, position, side, raw_price):
    async def scenario():
        strategy, connector, pending = _supervisor(tmp_path, position)
        args = (side, "binance_perpetual", "BTC-USDT", Decimal("0.5"), OrderType.LIMIT_MAKER,
                raw_price, PositionAction.OPEN)
        with pytest.raises(pending) as waiting:
            strategy._guarded_order(*args)
        assert not strategy.sent
        assert len(strategy.net_guard.active_reservations) == 1
        await waiting.value.ready
        checkpoint = json.loads(strategy._store.path.read_text())
        assert checkpoint["order_reservations"][0]["remaining_base"] == "0.5"
        order_id = strategy._guarded_order(*args)
        assert order_id and len(strategy.sent) == 1
        submitted = strategy.sent[0][1]
        amount, price, action = submitted[2], submitted[4], submitted[5]
        assert connector.quantize_order_price("BTC-USDT", price) == price
        assert action == PositionAction.CLOSE
        assert strategy._profitable_pmm_reduction(side, amount, price)
        await strategy._store.flush()

    asyncio.run(scenario())


def test_gateway_rejects_reuse_of_fill_capacity_before_connector_position_update(tmp_path):
    async def scenario():
        strategy, _, _ = _supervisor(tmp_path)
        strategy.ledger.record_fill(fill_id="new", side=LedgerSide.BUY, amount_base=Decimal("1"),
                                    price=Decimal("100"), fee_quote=Decimal("0"))
        with pytest.raises(RuntimeError, match="reconciliation"):
            strategy.buy("binance_perpetual", "BTC-USDT", Decimal("1"), OrderType.LIMIT_MAKER, Decimal("99"))
        assert not strategy.sent and not strategy.net_guard.active_reservations

    asyncio.run(scenario())


@pytest.mark.parametrize("account_first", [False, True])
@pytest.mark.parametrize("side", [TradeType.BUY, TradeType.SELL])
def test_fill_account_event_order_and_duplicate_do_not_double_count_position(tmp_path, account_first, side):
    async def scenario():
        strategy, connector, _ = _supervisor(tmp_path)
        signed = Decimal("1") if side == TradeType.BUY else Decimal("-1")
        strategy._last_actual_position = signed if account_first else Decimal("0")
        connector.position = strategy._last_actual_position
        strategy.markout = MarkoutTracker()
        strategy._attribute_order_reservations = lambda *_: None
        revalidated = []
        strategy._revalidate_resting_orders = lambda _, position, mid: revalidated.append(position)
        event = SimpleNamespace(
            trading_pair="BTC-USDT", order_id="order", exchange_trade_id="trade",
            timestamp=10, amount=1, price=100, order_type=OrderType.LIMIT_MAKER, trade_type=side,
            trade_fee=SimpleNamespace(fee_amount_in_token=lambda *_: Decimal("0")),
        )
        strategy.did_fill_order(event)
        strategy.did_fill_order(event)
        assert strategy.ledger.signed_position_base == signed
        assert revalidated == [signed, signed]
        assert not strategy._ledger_reconciled
        assert len(strategy.markout.pending) == 1
        assert not strategy.sent
        await strategy._store.flush()

    asyncio.run(scenario())


def test_changed_state_invalidates_durable_prepared_order(tmp_path):
    async def scenario():
        strategy, _, pending = _supervisor(tmp_path)
        args = ("binance_perpetual", "BTC-USDT", Decimal("1"), OrderType.LIMIT_MAKER, Decimal("99"))
        with pytest.raises(pending) as waiting:
            strategy.buy(*args)
        await waiting.value.ready
        strategy.state_machine.current_state = ExecutionState.HALT
        strategy._discard_stale_preparations()
        with pytest.raises(RuntimeError, match="Accumulation"):
            strategy.buy(*args)
        assert not strategy.sent and not strategy.net_guard.active_reservations
        await strategy._store.flush()

    asyncio.run(scenario())


def test_neutralizer_resumes_its_own_reservation_after_durable_write(tmp_path):
    async def scenario():
        strategy, _, _ = _supervisor(tmp_path, Decimal("1"))
        strategy.state_machine.current_state = ExecutionState.HALT
        strategy._neutralize(Decimal("1"))
        assert not strategy.sent
        assert strategy._neutralization_pending_signature is not None
        await strategy._store.flush()
        strategy._neutralize(Decimal("1"))
        assert len(strategy.sent) == 1
        assert strategy._neutralization_maker_order_id is not None
        await strategy._store.flush()

    asyncio.run(scenario())


def test_financial_recovery_keeps_loss_hwm_and_halt_after_spread_change(tmp_path):
    strategy, _, _ = _supervisor(tmp_path)
    strategy._store.save(_financial_state(), "old-config")
    strategy._restore_state()
    assert not strategy._recovery_blocked
    assert strategy.ledger.realized_trading_pnl_quote == Decimal("-250")
    assert strategy.ledger.strategy_equity_high_watermark == Decimal("11000")
    assert strategy.state_machine.current_state == ExecutionState.HALT
    assert strategy.state_machine.halt_reason == "DAILY_LOSS"


def test_bad_financial_recovery_latches_halt_and_preserves_file(tmp_path):
    strategy, _, _ = _supervisor(tmp_path)
    strategy._store.path.write_text("not json")
    strategy._restore_state()
    assert strategy._recovery_blocked and strategy.state_machine.current_state == ExecutionState.HALT
    assert strategy._store.path.read_text() == "not json"


def test_unknown_flat_fee_is_retained_and_applied_once(tmp_path):
    async def scenario():
        strategy, _, _ = _supervisor(tmp_path)
        class Fee:
            resolved = False

            def to_json(self):
                return {"flat_fees": [{"token": "BNB", "amount": "0.001"}], "percent": "0"}

            def fee_amount_in_token(self, *_):
                if not self.resolved:
                    raise ValueError("BNB rate unavailable")
                return Decimal("0.6")

        fee = Fee()
        strategy.ledger.record_fill(fill_id="fee-fill", side=LedgerSide.BUY, amount_base=Decimal("2"),
                                    price=Decimal("100"), fee_quote=Decimal("0"))
        event = SimpleNamespace(exchange_trade_id="fee-fill", trade_fee=fee, price=100, amount=2)
        assert strategy._event_fee_quote(event) is None
        assert strategy._pending_fees["fee-fill"]["fee"]["flat_fees"][0]["token"] == "BNB"
        assert not strategy._fees_available
        strategy._resolve_pending_fees.__func__.__globals__["TradeFeeBase"] = SimpleNamespace(from_json=lambda _: fee)
        strategy._resolve_pending_fees()
        assert strategy._pending_fees
        fee.resolved = True
        strategy._resolve_pending_fees()
        strategy._resolve_pending_fees()
        assert not strategy._pending_fees
        assert strategy.ledger.trading_fees_quote == Decimal("0.6")
        assert strategy.ledger.open_lots[0].entry_fee_quote == Decimal("0.6")
        await strategy._store.flush()

    asyncio.run(scenario())


def test_packaged_yaml_copies_match_native_locations():
    for packaged, deployed in (
        ("conf_perp_mm_guarded.yml", "scripts"), ("pmm_mister_guarded.yml", "controllers"),
    ):
        source = (REPO_ROOT / "scripts/perp_mm_guarded/conf" / packaged).read_text()
        assert source == (REPO_ROOT / "conf" / deployed / packaged).read_text()
    raw = yaml.safe_load((REPO_ROOT / "conf/scripts/conf_perp_mm_guarded.yml").read_text())
    assert raw["script_file_name"] == "perp_mm_guarded_v2.py"
    assert (REPO_ROOT / "scripts" / raw["script_file_name"]).is_file()
    assert raw["basis_mode"] == "SAME_MARKET"


def _binance_telemetry_connector():
    namespace = dict(globals(), web_utils=None, CONSTANTS=SimpleNamespace(DOMAIN="binance_perpetual"),
                     PositionSide=PositionSide,
                     s_decimal_NaN=Decimal("NaN"))
    cls = _source_class(
        "hummingbot/connector/derivative/binance_perpetual/binance_perpetual_derivative.py",
        "BinancePerpetualDerivative", namespace, base=object,
    )
    connector = cls.__new__(cls)
    connector._account_risk_updated_at = connector._liquidation_updated_at = 0.0
    connector._account_margin_balance = connector._account_margin_ratio = None
    connector._liquidation_prices = {}
    connector.margin_call_active = False
    return connector, namespace


def test_binance_telemetry_uses_margin_balance_and_maintenance_not_initial_margin():
    connector, _ = _binance_telemetry_connector()
    connector._update_account_risk_snapshot({"totalMarginBalance": "1000", "totalMaintMargin": "25",
                                            "totalInitialMargin": "500"})
    connector._liquidation_updated_at = time.monotonic()
    assert connector.account_margin_balance == Decimal("1000")
    assert connector.account_margin_ratio == Decimal("0.025")
    assert connector.account_risk_snapshot_age < 1
    connector._account_risk_updated_at = 0
    assert connector.account_risk_snapshot_age == float("inf")


@pytest.mark.parametrize("payload", [{}, {"totalMarginBalance": "0", "totalMaintMargin": "0"},
                                     {"totalMarginBalance": "NaN", "totalMaintMargin": "1"}])
def test_missing_or_invalid_binance_margin_telemetry_is_not_zero(payload):
    connector, _ = _binance_telemetry_connector()
    connector._update_account_risk_snapshot(payload)
    assert connector.account_margin_balance is None and connector.account_margin_ratio is None
    assert connector.account_risk_snapshot_age == float("inf")


def test_binance_liquidation_price_is_keyed_by_hummingbot_pair_and_cleared_when_flat():
    async def scenario():
        connector, namespace = _binance_telemetry_connector()
        namespace["CONSTANTS"] = SimpleNamespace(POSITION_INFORMATION_URL="positions")
        namespace["Position"] = lambda **kwargs: SimpleNamespace(**kwargs)
        payload = [{"symbol": "BTCUSDT", "positionSide": "BOTH", "unRealizedProfit": "1",
                    "entryPrice": "100", "positionAmt": "2", "leverage": "3", "liquidationPrice": "70"}]

        async def get(**_):
            return payload

        async def pair(_):
            return "BTC-USDT"

        connector._api_get = get
        connector.trading_pair_associated_to_exchange_symbol = pair
        connector._perpetual_trading = SimpleNamespace(position_key=lambda *args: "key", set_position=lambda *_: None,
                                                        remove_position=lambda *_: None)
        await connector._update_positions()
        assert connector.get_position_liquidation_price("BTC-USDT") == Decimal("70")
        assert connector.get_position_liquidation_price("BTCUSDT") is None
        payload[0]["positionAmt"] = "0"
        await connector._update_positions()
        assert connector.get_position_liquidation_price("BTC-USDT") is None

    asyncio.run(scenario())


def test_config_update_with_two_levels_is_atomic(tmp_path):
    from pydantic import BaseModel, ConfigDict, Field, model_validator
    from typing import List, Optional, Tuple
    namespace = dict(globals(), Field=Field, model_validator=model_validator, List=List, Optional=Optional,
                     Tuple=Tuple, ONE=Decimal("1"), ZERO=Decimal("0"))

    class BaseConfig(BaseModel):
        model_config = ConfigDict(validate_assignment=True)
        total_amount_quote: Decimal = Decimal("1000")

    cfg_type = _source_class("controllers/generic/pmm_mister_guarded.py", "PMMisterGuardedConfig",
                             dict(namespace, _is_supported_perpetual_connector=lambda _: True), base=BaseConfig)
    original = cfg_type()
    with pytest.raises(ValueError):
        original.buy_spreads = [0.001, 0.002]
    # Use a fresh original: Pydantic assignment itself can leave the rejected field changed.
    original = cfg_type()
    values = {name: getattr(original, name) for name in type(original).model_fields}
    values.update(buy_spreads=[0.001, 0.002], buy_amounts_pct=[Decimal("0.6"), Decimal("0.4")])
    # Exercise the actual supervisor update, including its injected fields.
    strategy, _, _ = _supervisor(tmp_path)
    strategy.config.buy_spread_multipliers = [Decimal("1"), Decimal("2")]
    strategy.config.buy_amounts_pct = values["buy_amounts_pct"]
    strategy.markout = MarkoutTracker()
    controller = SimpleNamespace(config=original)
    strategy.controllers = {"pmm_mister_guarded": controller}
    strategy._update_pmm_controller(Decimal("10000"), SimpleNamespace(natr=Decimal("0.002")), Decimal("0"))
    validated = controller.config
    assert len(validated.buy_spreads) == len(validated.buy_amounts_pct) == 2
    assert len(original.buy_spreads) == len(original.buy_amounts_pct) == 3
    assert validated.authoritative_signed_position_base == 0


@pytest.mark.parametrize("kwargs,message", [
    ({"enable_high_grid": True}, "PMM-only"),
    ({"basis_mode": BasisMode.ABSOLUTE_MATCHED_PERP}, "SAME_MARKET"),
    ({"basis_mode": BasisMode.ROLLING_EXPECTED_BASIS}, "SAME_MARKET"),
    ({"execution_connector": "missing_perpetual", "candles_connector": "missing_perpetual"}, "not installed"),
])
def test_runtime_config_rejects_unimplemented_profiles(kwargs, message):
    from pydantic import Field, model_validator
    from typing import List
    namespace = dict(globals(), Field=Field, model_validator=model_validator, List=List,
                     AllConnectorSettings=SimpleNamespace(get_connector_settings=lambda: {"binance_perpetual": None}))
    cfg_type = _source_class("scripts/perp_mm_guarded/main.py", "AncientFinchV2Config", namespace,
                             base=AncientFinchCoreConfig)
    with pytest.raises(ValueError, match=message):
        cfg_type(**kwargs)


def test_binance_equity_requires_fresh_real_telemetry(tmp_path):
    strategy, connector, _ = _supervisor(tmp_path)
    connector.account_margin_balance = Decimal("10001")
    assert strategy._account_equity(connector) == Decimal("10001")
    connector.account_risk_snapshot_age = 11
    with pytest.raises(ValueError, match="stale"):
        strategy._account_equity(connector)


def test_exported_financial_snapshot_does_not_change_when_more_fills_arrive():
    ledger = StrategyLedger(Decimal("10000"))
    ledger.record_fill(fill_id="first", side=LedgerSide.BUY, amount_base=Decimal("1"),
                       price=Decimal("100"), fee_quote=Decimal("0"))
    old = ledger.to_dict()
    ledger.record_fill(fill_id="second", side=LedgerSide.BUY, amount_base=Decimal("1"),
                       price=Decimal("101"), fee_quote=Decimal("0"))
    new = ledger.to_dict()
    assert old["processed_fill_ids"] == ["first"]
    assert new["processed_fill_ids"] == ["first", "second"]


def test_configured_leverage_is_applied_in_live(tmp_path):
    strategy, connector, _ = _supervisor(tmp_path)
    calls = []
    strategy.config.leverage = 3
    connector.enable_account_risk_telemetry = lambda: calls.append("telemetry")
    connector.set_position_mode = lambda mode: calls.append(mode)
    connector.set_leverage = lambda pair, value: calls.append((pair, value))
    strategy.apply_initial_setting()
    assert calls == ["telemetry", PositionMode.ONEWAY, ("BTC-USDT", 3)]


def test_executor_loop_awaits_preparation_without_counting_order_failures():
    async def scenario():
        namespace = dict(globals(), lru_cache=lru_cache, PriceType=PriceType)
        pending = _source_class("hummingbot/strategy_v2/executors/executor_base.py", "OrderSubmissionPending", namespace)
        cls = _source_class("hummingbot/strategy_v2/executors/executor_base.py", "ExecutorBase", namespace, base=object)
        executor = cls.__new__(cls)
        executor.terminated = asyncio.Event()
        executor.update_interval = 0
        ready = asyncio.get_running_loop().create_future()
        calls = []

        async def on_start():
            pass

        async def control():
            calls.append("control")
            if len(calls) == 1:
                asyncio.get_running_loop().call_soon(ready.set_result, 1)
                raise pending(ready)
            executor.terminated.set()

        executor.on_start = on_start
        executor.control_task = control
        executor.evaluate_max_retries = lambda: calls.append("evaluate")
        executor.on_stop = lambda: calls.append("stop")
        executor.logger = lambda: logging.getLogger("executor-unit")
        await executor.control_loop()
        assert calls == ["control", "control", "evaluate", "stop"]

    asyncio.run(scenario())


@pytest.mark.skipif(importlib.util.find_spec("hummingbot.core.data_type.limit_order") is None,
                    reason="Requires a compiled Hummingbot environment")
def test_compiled_native_loader_loads_supervisor_and_controller():
    from hummingbot.core.trading_core import TradingCore
    raw = yaml.safe_load((REPO_ROOT / "conf/scripts/conf_perp_mm_guarded.yml").read_text())
    owner = SimpleNamespace(_load_strategy_config=lambda: raw)
    strategy_class, config = TradingCore.load_v2_class(owner, "perp_mm_guarded_v2")
    assert strategy_class.__name__ == "AncientFinchV2"
    assert config.script_file_name == "perp_mm_guarded_v2.py"
    controller, = config.load_controller_configs()
    assert controller.get_controller_class().__name__ == "PMMisterGuarded"
