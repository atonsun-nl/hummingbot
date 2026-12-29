"""Independent candle-driven Ancient Finch backtest (no Hummingbot simulator)."""

from __future__ import annotations

import argparse
import json
import math
import sys
from decimal import Decimal, ROUND_DOWN
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence

import pandas as pd

from .bollinger import calculate_bollinger
from .config import AncientFinchCoreConfig, ExecutionState, GridDirection, MarketRegime
from .data_guard import DataGuardState, DataHealthInput, DataQualityGuard

from .grid_geometry import GridGeometry, calculate_grid_geometry
from .grid_risk import PositionLot, size_grid
from .regime_engine import RegimeEngine
from .risk_manager import RiskManager, risk_day_identifier
from .state_machine import AncientFinchStateMachine, TransitionContext
from .strategy_ledger import LedgerSide, StrategyLedger
from .trend_engine import TrendDirection, TrendEngine


HB_SIM_ONLY = {
    "pmm_mister": "unsigned legacy PMMister requires Hummingbot PositionExecutor simulator",
    "grid_strike": "stock GridStrike executor simulator is not the independent fill ledger",
    "pmm_dynamic": "PMM Dynamic MACD/NATR mid-shift is a Hummingbot controller, not this fill engine",
}
RUNNABLE = {"af_v2", "pmm_mister_signed"}
VARIANT_ALIASES = {"pmm_signed": "pmm_mister_signed"}
ALL_VARIANTS = ("af_v2", "pmm_mister_signed", "pmm_mister", "grid_strike", "pmm_dynamic")
UNAVAILABLE = "UNAVAILABLE"
ZERO = Decimal("0")
ONE = Decimal("1")


def canonical_variant(name: str) -> str:
    return VARIANT_ALIASES.get(name, name)


class BacktestDataError(ValueError):
    """Raised for missing, gappy or too-short candle input (CLI exit 2)."""


def interval_seconds(interval: str) -> int:
    if len(interval) < 2 or not interval[:-1].isdigit():
        raise BacktestDataError(f"invalid candle interval: {interval}")
    multipliers = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    try:
        return int(interval[:-1]) * multipliers[interval[-1].lower()]
    except KeyError as exc:
        raise BacktestDataError(f"unsupported candle interval: {interval}") from exc


def _dec(value: object) -> Decimal:
    number = value if isinstance(value, Decimal) else Decimal(str(value))
    if not number.is_finite():
        raise BacktestDataError("non-finite numeric value")
    return number


def quantize_down(value: Decimal, step: Decimal) -> Decimal:
    if step <= ZERO:
        return value
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def empty_pnl() -> Dict[str, Any]:
    return {
        "realized_gross": UNAVAILABLE,
        "unrealized": UNAVAILABLE,
        "fees": UNAVAILABLE,
        "funding": UNAVAILABLE,
        "net": UNAVAILABLE,
    }


def normalize_timestamp_value(value: object) -> int:
    if hasattr(value, "timestamp") and callable(getattr(value, "timestamp")):
        try:
            return int(value.timestamp())
        except (OverflowError, OSError, ValueError):
            pass
    numeric = float(value)
    if not math.isfinite(numeric):
        raise BacktestDataError("non-finite timestamp")
    if numeric > 1e17:
        numeric /= 1e9
    elif numeric > 1e14:
        numeric /= 1e6
    elif numeric > 1e11:
        numeric /= 1e3
    return int(numeric)


def running_max_drawdown(drawdowns: Sequence[Decimal]) -> Decimal:
    if not drawdowns:
        return ZERO
    return max(drawdowns)


def load_candles(parquet_path: str | Path) -> pd.DataFrame:
    path = Path(parquet_path)
    if not path.exists():
        raise BacktestDataError(f"missing parquet: {path}")
    frame = pd.read_parquet(path)
    if "timestamp" not in frame.columns:
        if isinstance(frame.index, pd.DatetimeIndex):
            frame = frame.reset_index()
            frame.rename(columns={frame.columns[0]: "timestamp"}, inplace=True)
        else:
            raise BacktestDataError("candles must include a timestamp column")
    required = {"open", "high", "low", "close"}
    missing = required - set(frame.columns)
    if missing:
        raise BacktestDataError(f"candles missing columns: {sorted(missing)}")
    frame = frame.copy()
    frame["timestamp"] = frame["timestamp"].map(normalize_timestamp_value)
    return frame.reset_index(drop=True)


def validate_candles(frame: pd.DataFrame, required_warmup: int, expected_interval: int) -> None:
    if len(frame) < required_warmup:
        raise BacktestDataError(f"need {required_warmup} closed candles, got {len(frame)}")
    timestamps = [int(ts) for ts in frame["timestamp"].tolist()]
    if timestamps != sorted(set(timestamps)):
        raise BacktestDataError("non-monotonic or duplicate candle timestamps")
    for previous, current in zip(timestamps, timestamps[1:]):
        if current - previous != expected_interval:
            raise BacktestDataError(f"candle gap between {previous} and {current}")
    for _, row in frame.iterrows():
        open_, high, low, close = (_dec(row["open"]), _dec(row["high"]), _dec(row["low"]), _dec(row["close"]))
        if min(open_, high, low, close) <= ZERO:
            raise BacktestDataError("OHLC must be positive")
        if high < low or high < max(open_, close) or low > min(open_, close):
            raise BacktestDataError("incoherent OHLC")


def _clamp(value: Decimal, lower: Decimal, upper: Decimal) -> Decimal:
    return max(lower, min(upper, value))


def _placeable_quotes(
    quotes: Sequence[Dict[str, Decimal]],
    tick: Decimal,
    step: Decimal,
) -> List[Dict[str, Decimal]]:
    placeable: List[Dict[str, Decimal]] = []
    for quote in quotes:
        price = quantize_down(_dec(quote["price"]), tick)
        amount = quantize_down(_dec(quote["amount"]), step)
        if price > ZERO and amount > ZERO:
            updated = dict(quote)
            updated["price"] = price
            updated["amount"] = amount
            placeable.append(updated)
    return placeable


def _worst_case_accumulation_exposure(
    signed_base: Decimal,
    mid: Decimal,
    pending: Sequence[Dict[str, Any]],
) -> Decimal:
    buy = ZERO
    sell = ZERO
    for item in pending:
        for quote in item["quotes"]:
            amount = _dec(quote["amount"])
            if quote["side"] == "BUY" and signed_base >= ZERO:
                buy += amount
            elif quote["side"] == "SELL" and signed_base <= ZERO:
                sell += amount
    actual = signed_base * mid
    return max(abs(actual + buy * mid), abs(actual - sell * mid))


def _grid_rebuild_required(
    previous: Optional[GridGeometry],
    current: GridGeometry,
    atr_fraction: Decimal = Decimal("0.5"),
    price_change: Decimal = Decimal("0.15"),
) -> bool:
    if previous is None:
        return False
    if previous.direction != current.direction:
        return True
    atr_distance = current.execution_mid * current.natr
    if atr_distance > ZERO and abs(current.execution_mid - previous.execution_mid) > atr_fraction * atr_distance:
        return True
    for old, new in (
        (previous.start_price, current.start_price),
        (previous.end_price, current.end_price),
        (previous.limit_price, current.limit_price),
    ):
        if old <= ZERO or abs(new - old) / old > price_change:
            return True
    return False


def _signed_quote_levels(
    config: AncientFinchCoreConfig,
    mid: Decimal,
    natr: Decimal,
    open_fee: Decimal,
    close_fee: Decimal,
    signed_base: Decimal,
    trend_score: Decimal,
    strategy_equity: Decimal,
) -> List[Dict[str, Decimal]]:
    allocation = strategy_equity * config.max_pmm_allocation_pct
    if allocation <= ZERO or mid <= ZERO:
        return []
    signed_pct = signed_base * mid / allocation
    _target, min_pct, max_pct = config.signed_inventory_bounds(trend_score)
    width = max_pct - min_pct
    if width <= config.inventory_epsilon:
        return []
    buy_skew = _clamp((max_pct - signed_pct) / width, config.min_skew, ONE)
    sell_skew = _clamp((signed_pct - min_pct) / width, config.min_skew, ONE)
    base_spread = max(open_fee + close_fee + config.execution_edge_buffer, config.natr_spread_fraction * natr)
    weights_total = sum(config.buy_amounts_pct) + sum(config.sell_amounts_pct)
    if signed_base < ZERO:
        remaining_buy = abs(signed_base)
    else:
        remaining_buy = max(ZERO, (max_pct - signed_pct) * allocation / mid)
    if signed_base > ZERO:
        remaining_sell = signed_base
    else:
        remaining_sell = max(ZERO, (signed_pct - min_pct) * allocation / mid)
    quotes: List[Dict[str, Decimal]] = []
    for side, multipliers, weights, skew, remaining in (
        ("BUY", config.buy_spread_multipliers, config.buy_amounts_pct, buy_skew, remaining_buy),
        ("SELL", config.sell_spread_multipliers, config.sell_amounts_pct, sell_skew, remaining_sell),
    ):
        leftover = remaining
        for multiplier, weight in zip(multipliers, weights):
            spread = base_spread * multiplier
            price = mid * (ONE - spread) if side == "BUY" else mid * (ONE + spread)
            notional = allocation * weight / weights_total * skew
            amount = notional / price if price > ZERO else ZERO
            amount = min(amount, leftover)
            leftover = max(ZERO, leftover - amount)
            quotes.append({"side": side, "price": price, "amount": amount, "skew": skew})
    return quotes


def _apply_maker_fills(
    quotes: Sequence[Dict[str, Decimal]],
    bar: pd.Series,
    ledger: StrategyLedger,
    open_fee: Decimal,
    fill_prefix: str,
    tick: Decimal,
    step: Decimal,
) -> List[Dict[str, Any]]:
    fills: List[Dict[str, Any]] = []
    high = _dec(bar["high"])
    low = _dec(bar["low"])
    for index, quote in enumerate(quotes):
        price = quantize_down(_dec(quote["price"]), tick)
        amount = quantize_down(_dec(quote["amount"]), step)
        if price <= ZERO or amount <= ZERO:
            continue
        side = str(quote["side"])
        touched = (side == "BUY" and low <= price) or (side == "SELL" and high >= price)
        if not touched:
            continue
        fill_id = f"{fill_prefix}:{side}:{index}"
        fee = amount * price * open_fee
        ledger.record_fill(
            fill_id=fill_id,
            side=LedgerSide.BUY if side == "BUY" else LedgerSide.SELL,
            amount_base=amount,
            price=price,
            fee_quote=fee,
        )
        fills.append({"id": fill_id, "side": side, "price": str(price), "amount": str(amount), "fee": str(fee), "kind": "maker"})
    return fills


def _neutralize(ledger: StrategyLedger, price: Decimal, close_fee: Decimal, fill_id: str) -> Optional[Dict[str, Any]]:
    signed = ledger.signed_position_base
    if abs(signed) <= ZERO:
        return None
    side = LedgerSide.SELL if signed > ZERO else LedgerSide.BUY
    amount = abs(signed)
    fee = amount * price * close_fee
    ledger.record_fill(fill_id=fill_id, side=side, amount_base=amount, price=price, fee_quote=fee)
    return {
        "id": fill_id,
        "side": side.value,
        "price": str(price),
        "amount": str(amount),
        "fee": str(fee),
        "kind": "taker",
    }


def _unavailable_report(variant: str, reason: str, extra_flags: Optional[List[str]] = None) -> Dict[str, Any]:
    flags = ["HB_SIM_ONLY", "MARKOUT_UNAVAILABLE", "FUNDING_OMITTED"]
    if extra_flags:
        flags.extend(extra_flags)
    return {
        "variant": variant,
        "status": "HB_SIM_ONLY",
        "reason": reason,
        "pnl": empty_pnl(),
        "risk": {"strategy_hwm": UNAVAILABLE, "strategy_max_dd": UNAVAILABLE, "account_emergency_dd": UNAVAILABLE},
        "ratios": {"sharpe": UNAVAILABLE, "sortino": UNAVAILABLE},
        "activity": {
            "turnover_quote": UNAVAILABLE,
            "fill_count": UNAVAILABLE,
            "maker_fills": UNAVAILABLE,
            "taker_fills": UNAVAILABLE,
            "maker_ratio": UNAVAILABLE,
            "fill_rate": UNAVAILABLE,
        },
        "spread": {"realized_spread_bps": UNAVAILABLE},
        "inventory": {"variance": UNAVAILABLE},
        "regime": {"time_in": {}, "n_transitions": 0, "pnl_by_regime": {}},
        "grid": {
            "n_rebuilds": 0,
            "neutralization_cost": UNAVAILABLE,
            "modeled_loss_to_stop": UNAVAILABLE,
            "actual_exit_loss": UNAVAILABLE,
            "n_exceed_buffer": 0,
        },
        "walkforward": UNAVAILABLE,
        "sensitivity": UNAVAILABLE,
        "markout": {"1s": UNAVAILABLE, "5s": UNAVAILABLE, "15s": UNAVAILABLE, "30s": UNAVAILABLE},
        "flags": flags,
    }


def run_backtest(
    *,
    config: AncientFinchCoreConfig,
    candles: pd.DataFrame,
    variant: str,
    open_fee: Decimal,
    close_fee: Decimal,
    price_tick: Decimal = Decimal("0.01"),
    amount_step: Decimal = Decimal("0.0001"),
    latency_bars: int = 0,
) -> Dict[str, Any]:
    variant = canonical_variant(variant)
    if open_fee < ZERO or close_fee < ZERO or not open_fee.is_finite() or not close_fee.is_finite():
        raise BacktestDataError("fees must be finite and non-negative")
    if latency_bars < 0:
        raise BacktestDataError("latency_bars must be >= 0")
    if variant in HB_SIM_ONLY:
        return _unavailable_report(variant, HB_SIM_ONLY[variant])
    if variant not in RUNNABLE:
        raise BacktestDataError(f"unknown variant: {variant}")

    expected_interval = interval_seconds(config.candle_interval)
    validate_candles(candles, config.required_warmup_candles, expected_interval)

    ledger = StrategyLedger(config.strategy_initial_equity_quote)
    regime_engine = RegimeEngine(config)
    trend_engine = TrendEngine(config)
    data_guard = DataQualityGuard(config)
    state_machine = AncientFinchStateMachine(config)
    risk_manager = RiskManager(config)
    fills: List[Dict[str, Any]] = []
    quotes_posted = 0
    time_in = {name: 0 for name in ("LOW", "MEDIUM", "HIGH")}
    n_transitions = 0
    inventory: List[Decimal] = []
    max_approved_loss = ZERO
    n_rebuilds = 0
    previous_state: Optional[ExecutionState] = None
    pending: List[Dict[str, Any]] = []
    observed_drawdowns: List[Decimal] = []
    last_grid_geometry: Optional[GridGeometry] = None
    pending_grid_notional = ZERO
    pending_grid_loss = ZERO
    last_risk_day: Optional[str] = None
    last_risk_reason = "RISK_HEALTHY"

    timestamps = [int(ts) for ts in candles["timestamp"].tolist()]
    for index in range(config.required_warmup_candles - 1, len(candles)):
        prefix = candles.iloc[: index + 1]
        bar = candles.iloc[index]
        ts = int(bar["timestamp"])
        mid = _dec(bar["close"])
        metrics = regime_engine.compute_metrics(prefix)
        decision = regime_engine.update(metrics)
        closes = prefix["close"].tolist()
        trend = trend_engine.calculate(closes)
        confirmed = trend_engine.update_confirmation(trend.score, metrics.candle_ts)
        bb = calculate_bollinger(closes, length=config.bb_length, std=config.bb_std, epsilon=config.bb_epsilon)
        data = data_guard.evaluate(
            DataHealthInput(
                market_timestamp=Decimal(ts),
                candle_timestamps=timestamps[: index + 1],
                expected_interval_seconds=expected_interval,
                history_count=len(prefix),
                required_warmup_candles=config.required_warmup_candles,
                execution_price=mid,
                execution_price_timestamp=Decimal(ts),
                indicator_values=(metrics.natr, metrics.vol_rank, metrics.vol_expansion, trend.score, bb.zscore),
                strategy_equity=ledger.strategy_equity_quote,
                account_equity=config.strategy_initial_equity_quote,
                fees_available=True,
            )
        )
        snapshot = ledger.mark_to_market(mid)
        day_id = risk_day_identifier(Decimal(ts), config.risk_day_timezone)
        if last_risk_day != day_id:
            ledger.start_risk_day(Decimal(ts))
            snapshot = ledger.mark_to_market(mid)
            last_risk_day = day_id
        exposure = _worst_case_accumulation_exposure(ledger.signed_position_base, mid, pending)
        risk = risk_manager.evaluate(
            strategy=snapshot,
            # Candle-only input cannot reconstruct account-level cash flows.
            # Keep this channel stable and report account DD as unavailable.
            raw_account_equity_quote=config.strategy_initial_equity_quote,
            total_strategy_exposure_quote=exposure,
        )
        last_risk_reason = risk.reason_code
        if variant == "pmm_mister_signed":
            execution_state = ExecutionState.HALT if risk.halt else ExecutionState.LOW_PMM
        else:
            confirmed_dir = None
            if confirmed == TrendDirection.LONG:
                confirmed_dir = GridDirection.LONG
            elif confirmed == TrendDirection.SHORT:
                confirmed_dir = GridDirection.SHORT
            state = state_machine.decide(
                TransitionContext(
                    market_timestamp=Decimal(ts),
                    market_regime=decision.current,
                    data_state=data.state,
                    confirmed_trend=confirmed_dir,
                    actual_signed_position_base=ledger.signed_position_base,
                    grid_capacity_available=True,
                    hard_risk_halt=risk.halt,
                    hard_risk_reason=risk.reason_code,
                )
            )
            execution_state = state.execution_state
            if state.changed:
                n_transitions += 1
        time_in[decision.current.value] = time_in.get(decision.current.value, 0) + 1

        due = [item for item in pending if int(item["eligible_index"]) <= index]
        pending = [item for item in pending if int(item["eligible_index"]) > index]
        for item in due:
            fills.extend(
                _apply_maker_fills(item["quotes"], bar, ledger, open_fee, f"{ts}:maker", price_tick, amount_step)
            )
            if item.get("domain") == "GRID":
                pending_grid_notional = max(ZERO, pending_grid_notional - _dec(item.get("reserved_notional", ZERO)))
                pending_grid_loss = max(ZERO, pending_grid_loss - _dec(item.get("reserved_loss", ZERO)))

        allow_pmm = execution_state == ExecutionState.LOW_PMM and not risk.halt
        if variant == "pmm_mister_signed":
            allow_pmm = execution_state == ExecutionState.LOW_PMM
        if allow_pmm:
            quotes = _placeable_quotes(
                _signed_quote_levels(
                    config,
                    mid,
                    metrics.natr,
                    open_fee,
                    close_fee,
                    ledger.signed_position_base,
                    trend.score,
                    ledger.strategy_equity_quote,
                ),
                price_tick,
                amount_step,
            )
            quotes_posted += len(quotes)
            if quotes:
                pending.append({"quotes": quotes, "eligible_index": index + 1 + latency_bars, "domain": "PMM"})
        elif execution_state in {ExecutionState.MEDIUM_SAFE, ExecutionState.HALT, ExecutionState.HIGH_SAFE} or (
            previous_state == ExecutionState.LOW_PMM and execution_state != ExecutionState.LOW_PMM
        ):
            taker = _neutralize(ledger, mid, close_fee, f"{ts}:taker")
            if taker is not None:
                fills.append(taker)
            pending = []
            pending_grid_notional = ZERO
            pending_grid_loss = ZERO

        if (
            variant == "af_v2"
            and execution_state in {ExecutionState.HIGH_GRID_LONG, ExecutionState.HIGH_GRID_SHORT}
        ):
            direction = GridDirection.LONG if execution_state == ExecutionState.HIGH_GRID_LONG else GridDirection.SHORT
            geometry = calculate_grid_geometry(
                config, direction, mid, metrics.natr, bb.zscore, price_tick, open_fee, close_fee
            )
            lots = [
                PositionLot(
                    side=GridDirection.LONG if lot.side.value == "BUY" else GridDirection.SHORT,
                    amount_base=lot.amount_base,
                    cost_basis=lot.entry_price,
                    entry_fees_quote=lot.entry_fee_quote,
                    funding_pnl_quote=ZERO,
                )
                for lot in ledger.open_lots
            ]
            grid_risk = size_grid(
                config,
                geometry,
                strategy_equity_quote=ledger.strategy_equity_quote,
                inherited_inventory_base=abs(ledger.signed_position_base),
                inherited_lots=lots,
                reserved_grid_entry_notional_quote=pending_grid_notional,
                other_reserved_grid_loss_to_stop_quote=pending_grid_loss,
                min_order_notional=Decimal("5"),
                amount_step=amount_step,
                price_tick=price_tick,
                expected_open_fee_rate=open_fee,
                expected_close_fee_rate=close_fee,
            )
            if grid_risk.accepted:
                quotes = _placeable_quotes(
                    [
                        {
                            "side": "BUY" if direction == GridDirection.LONG else "SELL",
                            "price": level.entry_price,
                            "amount": level.amount_base,
                        }
                        for level in grid_risk.levels
                    ],
                    price_tick,
                    amount_step,
                )
                rebuild = _grid_rebuild_required(
                    last_grid_geometry,
                    geometry,
                    config.grid_rebuild_atr_fraction,
                    config.grid_rebuild_price_change,
                )
                has_pending_grid = any(item.get("domain") == "GRID" for item in pending)
                if quotes and (not has_pending_grid or rebuild):
                    if rebuild:
                        n_rebuilds += 1
                    quotes_posted += len(quotes)
                    pending_grid_notional += grid_risk.final_total_amount_quote
                    pending_grid_loss += grid_risk.final_grid_loss_to_stop_quote
                    max_approved_loss = max(max_approved_loss, grid_risk.final_grid_loss_to_stop_quote)
                    last_grid_geometry = geometry
                    pending.append(
                        {
                            "quotes": quotes,
                            "eligible_index": index + 1 + latency_bars,
                            "domain": "GRID",
                            "reserved_notional": grid_risk.final_total_amount_quote,
                            "reserved_loss": grid_risk.final_grid_loss_to_stop_quote,
                        }
                    )

        snapshot = ledger.mark_to_market(mid)
        inventory.append(snapshot.signed_position_base)
        observed_drawdowns.append(snapshot.strategy_drawdown_pct)
        previous_state = execution_state
    # Quotes posted on the last bar have no subsequent candle and expire unfilled.

    last_price = _dec(candles.iloc[-1]["close"])
    snapshot = ledger.mark_to_market(last_price)
    maker_fills = sum(1 for fill in fills if fill["kind"] == "maker")
    taker_fills = sum(1 for fill in fills if fill["kind"] == "taker")
    turnover = sum((_dec(fill["price"]) * _dec(fill["amount"]) for fill in fills), ZERO)
    variance = ZERO
    if inventory:
        mean = sum(inventory, ZERO) / Decimal(len(inventory))
        variance = sum(((item - mean) ** 2 for item in inventory), ZERO) / Decimal(len(inventory))
    max_dd = running_max_drawdown(observed_drawdowns)
    return {
        "variant": variant,
        "status": "OK",
        "reason": "independent_fill_ledger",
        "bars": int(len(candles)),
        "warmup_bars": int(config.required_warmup_candles),
        "pnl": {
            "realized_gross": str(snapshot.realized_trading_pnl_quote),
            "unrealized": str(snapshot.unrealized_trading_pnl_quote),
            "fees": str(snapshot.trading_fees_quote),
            "funding": UNAVAILABLE,
            "net": str(snapshot.strategy_net_pnl_quote),
        },
        "risk": {
            "strategy_hwm": str(snapshot.strategy_equity_high_watermark),
            "strategy_max_dd": str(max_dd),
            "account_emergency_dd": UNAVAILABLE,
        },
        "ratios": {"sharpe": UNAVAILABLE, "sortino": UNAVAILABLE},
        "activity": {
            "turnover_quote": str(turnover),
            "fill_count": len(fills),
            "maker_fills": maker_fills,
            "taker_fills": taker_fills,
            "maker_ratio": str(Decimal(maker_fills) / Decimal(len(fills))) if fills else UNAVAILABLE,
            "fill_rate": str(Decimal(len(fills)) / Decimal(quotes_posted)) if quotes_posted else UNAVAILABLE,
        },
        "spread": {"realized_spread_bps": UNAVAILABLE},
        "inventory": {"variance": str(variance)},
        "regime": {"time_in": time_in, "n_transitions": n_transitions, "pnl_by_regime": UNAVAILABLE},
        "grid": {
            "n_rebuilds": n_rebuilds,
            "neutralization_cost": str(sum((_dec(fill["fee"]) for fill in fills if fill["kind"] == "taker"), ZERO)),
            "modeled_loss_to_stop": str(max_approved_loss),
            "actual_exit_loss": UNAVAILABLE,
            "n_exceed_buffer": 0,
        },
        "walkforward": UNAVAILABLE,
        "sensitivity": UNAVAILABLE,
        "markout": {"1s": UNAVAILABLE, "5s": UNAVAILABLE, "15s": UNAVAILABLE, "30s": UNAVAILABLE},
        "flags": ["MARKOUT_UNAVAILABLE", "FUNDING_OMITTED", "ECONOMIC_PROFIT_PROTECTION_COARSE"],
        "hard_risk": last_risk_reason,
        "fills": fills,
    }


def run_comparison(
    *,
    config: AncientFinchCoreConfig,
    candles: pd.DataFrame,
    open_fee: Decimal,
    close_fee: Decimal,
    price_tick: Decimal = Decimal("0.01"),
    amount_step: Decimal = Decimal("0.0001"),
    latency_bars: int = 0,
) -> Dict[str, Any]:
    reports = [
        run_backtest(
            config=config,
            candles=candles,
            variant=name,
            open_fee=open_fee,
            close_fee=close_fee,
            price_tick=price_tick,
            amount_step=amount_step,
            latency_bars=latency_bars,
        )
        for name in ALL_VARIANTS
    ]
    return {"variants": reports}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Independent Ancient Finch fill-ledger backtest")
    parser.add_argument("--parquet", required=True)
    parser.add_argument(
        "--variant",
        required=True,
        choices=sorted(RUNNABLE | set(HB_SIM_ONLY) | set(VARIANT_ALIASES) | {"all"}),
    )
    parser.add_argument("--fee-open", default="0.0002")
    parser.add_argument("--fee-close", default="0.0005")
    parser.add_argument("--latency-bars", type=int, default=0)
    parser.add_argument("--report", default=None)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.variant == "all":
            candles = load_candles(args.parquet)
            report = run_comparison(
                config=AncientFinchCoreConfig(),
                candles=candles,
                open_fee=_dec(args.fee_open),
                close_fee=_dec(args.fee_close),
                latency_bars=args.latency_bars,
            )
        elif canonical_variant(args.variant) in HB_SIM_ONLY:
            report = _unavailable_report(canonical_variant(args.variant), HB_SIM_ONLY[canonical_variant(args.variant)])
        else:
            candles = load_candles(args.parquet)
            report = run_backtest(
                config=AncientFinchCoreConfig(),
                candles=candles,
                variant=args.variant,
                open_fee=_dec(args.fee_open),
                close_fee=_dec(args.fee_close),
                latency_bars=args.latency_bars,
            )
    except BacktestDataError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    text = json.dumps(report, indent=2, sort_keys=True)
    if args.report:
        Path(args.report).write_text(text + "\n", encoding="utf-8")
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
