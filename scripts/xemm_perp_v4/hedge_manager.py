"""
XEMM Perp Tiered Scanner v4 — Hedge Manager.

Closing completed hedges with LIMIT/MARKET orders, monitoring
hanging hedges, quarantine management, stale order cancellation.
"""

import asyncio
import time
from collections import deque
from decimal import ROUND_CEILING, Decimal
from types import MappingProxyType
from typing import Deque, Dict, List, Optional, Set, Tuple

from hummingbot.core.data_type.common import OrderType, PositionAction, PriceType, TradeType
from hummingbot.core.data_type.trade_fee import TradeFeeBase
from hummingbot.strategy_v2.models.executors import CloseType

from .config import XEMMPerpTieredScannerConfig
from .execution_math import maker_exit_for_target, quote_to_usdt, round_trip_projection, scanner_pair, venue_pair
from .funding_carry import FundingCarryEngine
from .spread_engine import SpreadEngine


class HedgeManager:
    """Manages hedge closing, hanging-hedge monitoring, and quarantine."""

    def __init__(
        self,
        config: XEMMPerpTieredScannerConfig,
        connectors: dict,
        market_data_provider,
        spread_engine: SpreadEngine,
        logger,
    ):
        self.config = config
        self.connectors = connectors
        self.mdp = market_data_provider
        self.spread_engine = spread_engine
        self.logger = logger
        self.funding_carry = FundingCarryEngine(config, connectors)

        self.completed_hedges: Dict[str, Dict] = {}
        self.active_entries: Dict[str, Dict] = {}
        self.entry_risk_exit_ids: Set[str] = set()
        self.closed_executor_ids: Set[str] = set()
        self.pending_close_eids: Set[str] = set()
        self.pending_close_orders: Dict[str, Dict] = {}
        self.close_fail_counts: Dict[str, int] = {}

        # --- realized / unrealized PnL accounting (close-fill based) -----------
        # Truth source for THIS strategy: positions are closed by HedgeManager via
        # raw connector orders that no executor tracks, so executor.net_pnl_quote
        # only reflects the ENTRY spread. We rebuild the real round-trip PnL from
        # the actual close fills (captured via did_fill_order) vs the stored entry.
        self.realized_pnl_quote_total: Decimal = Decimal("0")  # net, fees included
        self.realized_hedge_count: int = 0
        self.close_order_index: Dict[str, Dict] = {}   # oid -> {eid, leg, is_maker}
        self.close_fills: Dict[str, Dict] = {}          # eid -> {leg: {base,notional,fee}}
        self.settling: Dict[str, Dict] = {}             # eid -> entry info awaiting flat
        self._accounting_recorder = None
        self._accounting_order_cycles = {}
        self._accounting_write = None
        self._accounting_write_failed = False
        self._last_saved_accounting_state = None
        self.stopping = False
        self.entry_halt_reason = ""
        self.pair_reentry_after = {}
        self.exit_snapshots = {}
        self._last_snapshot_log = {}
        self._processed_close_fills = set()
        self._estimated_close_fees = {}
        self._unconverted_close_fees = {}
        self.taker_close_sent: Dict[str, float] = {}    # eid -> ts of last taker mkt close

        # --- lead-lag gate: rolling (ts, m_mid, t_mid) history per pair ----------
        # Used to post the close limit only when the lagging maker venue is
        # mid-catch-up to the leading taker venue (non-adverse fill). Fed by
        # record_mids() each tick from on_tick.
        self._mid_hist: Dict[Tuple[str, str, str], Deque[Tuple[float, float, float]]] = {}

        self.executor_shutting_down_since: Dict[str, float] = {}
        self.hanging_hedge_executor_ids: Set[str] = set()
        self.quarantined_pairs: Dict[str, float] = {}
        self.quarantined_executor_ids: Set[str] = set()
        self.quarantine_events: List[float] = []

    # --------------------------------------------------- completed hedge closer

    def _get_pos_size(self, cn: str, pair: str, side: str = None) -> Decimal:
        connector = self.connectors.get(cn)
        if connector is None or not hasattr(connector, "account_positions"):
            return Decimal("Infinity")
        pair = venue_pair(cn, pair)
        total = Decimal("0")
        for pos in connector.account_positions.values():
            if pos.trading_pair != pair:
                continue
            amount = Decimal(str(pos.amount))
            if not amount.is_finite():
                return Decimal("Infinity")
            direction = getattr(getattr(pos, "position_side", None), "name", None)
            if direction not in ("LONG", "SHORT"):
                direction = "LONG" if amount > 0 else "SHORT"
            if side is None or direction == side:
                total += abs(amount)
        return total

    @staticmethod
    def _position_layout(info: Dict) -> Tuple[str, str, TradeType, TradeType]:
        if info["maker_side"] == TradeType.BUY:
            return "LONG", "SHORT", TradeType.SELL, TradeType.BUY
        return "SHORT", "LONG", TradeType.BUY, TradeType.SELL

    def _remaining_leg_size(self, eid: str, info: Dict, leg: str) -> Decimal:
        filled = self.close_fills.get(eid, {}).get(leg, {}).get("base", Decimal("0"))
        return max(Decimal("0"), Decimal(str(info.get(leg + "_amount", info["amount"]))) - filled)

    def _quote_rates(self, info):
        return tuple(quote_to_usdt(info[leg + "_cn"], info["pair"]) for leg in ("maker", "taker"))

    @staticmethod
    def _entry_fee_usdt(info, quote_rates):
        if "maker_entry_fee" in info and "taker_entry_fee" in info:
            return info["maker_entry_fee"] * quote_rates[0] + info["taker_entry_fee"] * quote_rates[1]
        return Decimal(str(info.get("entry_fee_quote", 0)))

    def _projection_fills(self, info: Dict, quote_rates=None) -> Dict[str, Decimal]:
        maker_rate, taker_rate = quote_rates if quote_rates is not None else self._quote_rates(info)
        fills = self.close_fills.get(info["eid"], {})
        maker, taker = fills.get("maker", {}), fills.get("taker", {})
        return {
            "maker_closed_base": maker.get("base", Decimal("0")),
            "taker_closed_base": taker.get("base", Decimal("0")),
            "maker_closed_quote": maker.get("notional", Decimal("0")) * maker_rate,
            "taker_closed_quote": taker.get("notional", Decimal("0")) * taker_rate,
            "paid_close_fees": maker.get("fee", Decimal("0")) * maker_rate + taker.get("fee", Decimal("0")) * taker_rate,
            "maker_amount": info.get("maker_amount", info["amount"]),
            "taker_amount": info.get("taker_amount", info["amount"]),
        }

    def _round_trip_projection(self, info, maker_exit, taker_exit, maker_is_post_only, quote_rates=None):
        quote_rates = self._quote_rates(info) if quote_rates is None else quote_rates
        maker_rate, taker_rate = quote_rates
        maker_fees, taker_fees = info.get("fee_rates", (
            (self.config.maker_fee_pct, self.config.taker_fee_pct),
            (self.config.maker_fee_pct, self.config.taker_fee_pct)))
        return round_trip_projection(
            amount=Decimal(str(info["amount"])), maker_entry=Decimal(str(info["maker_entry"])) * maker_rate,
            taker_entry=Decimal(str(info["taker_entry"])) * taker_rate, maker_exit=maker_exit * maker_rate,
            taker_exit=taker_exit * taker_rate, maker_is_long=info["maker_side"] == TradeType.BUY,
            entry_fee=self._entry_fee_usdt(info, quote_rates),
            maker_exit_cost_rate=(maker_fees[0] if maker_is_post_only else
                                  maker_fees[1] + self.config.slippage_buffer_pct),
            taker_exit_cost_rate=taker_fees[1] + self.config.slippage_buffer_pct,
            **self._projection_fills(info, quote_rates),
        )

    def _all_hedges(self):
        return {**self.completed_hedges, **self.settling}

    def has_pair(self, pair: str) -> bool:
        return any(info["pair"] == pair for info in self._all_hedges().values())

    def blocks_pair(self, pair: str) -> bool:
        if pair in self.quarantined_pairs:
            return True
        hedges = self._all_hedges()
        if any(
            info["pair"] == pair and (
                info.get("reconciliation_required", False) or info.get("missing_fill_data", False)
                or self._remaining_leg_size(eid, info, "maker") != self._remaining_leg_size(eid, info, "taker")
            ) for eid, info in hedges.items()
        ):
            return True
        expected = {}
        for eid, info in hedges.items():
            if info["pair"] != pair:
                continue
            maker_side, taker_side, _, _ = self._position_layout(info)
            for leg, side in (("maker", maker_side), ("taker", taker_side)):
                key = (info[leg + "_cn"], side)
                expected[key] = expected.get(key, Decimal("0")) + self._remaining_leg_size(eid, info, leg)
        # A lagging cache may temporarily block an entry, but must never invent a
        # close fill or release capacity belonging to another hedge.
        return any(self._get_pos_size(cn, pair, side) < amount for (cn, side), amount in expected.items())

    def _tracked_order(self, idx, oid):
        connector = self.connectors[idx["cn"]]
        tracker = getattr(connector, "_order_tracker", None)
        if tracker is not None:
            tracked = tracker.all_fillable_orders.get(oid)
        else:
            tracked = getattr(connector, "in_flight_orders", {}).get(oid)
        if tracked is not None:
            idx["tracked"] = tracked
        return tracked or idx.get("tracked")

    @property
    def display_name(self):
        return "xemm_perp_v4_accounting"

    @property
    def tracking_states(self):
        pending = {
            eid: info for eid, info in self._all_hedges().items()
            if all(self._remaining_leg_size(eid, info, leg) == 0 for leg in ("maker", "taker"))
            and not self._live_orders(eid)
        }
        # JSON strings preserve Decimal precision and the native entry/close amounts.
        def encode(value):
            if isinstance(value, Decimal):
                return {"decimal": str(value)}
            if isinstance(value, TradeType):
                return {"trade_type": value.name}
            raise TypeError(f"Unsupported accounting state {type(value)}")

        import json
        return {"version": 1, "payload": json.dumps({
            "pending": pending,
            "fills": {eid: self.close_fills.get(eid, {}) for eid in pending},
            "order_cycles": {
                **{oid: eid for oid, eid in self._accounting_order_cycles.items() if eid in pending},
                **{oid: idx["eid"] for oid, idx in self.close_order_index.items() if idx["eid"] in pending},
            },
            "fill_ids": [list(key) for key in self._processed_close_fills
                         if self._accounting_cycle_for_order(key[0]) in pending],
            "pending_fees": [
                [oid, ref, estimate, self._unconverted_close_fees.get((oid, ref))]
                for (oid, ref), estimate in self._estimated_close_fees.items()
                if self._accounting_cycle_for_order(oid) in pending
            ],
            "closed_ids": sorted(self.closed_executor_ids),
            "realized": self.realized_pnl_quote_total,
            "count": self.realized_hedge_count,
        }, default=encode)}

    def restore_tracking_states(self, state):
        import json

        def decode(value):
            if set(value) == {"decimal"}:
                return Decimal(value["decimal"])
            if set(value) == {"trade_type"}:
                return TradeType[value["trade_type"]]
            return value

        if state.get("version") != 1:
            raise ValueError("Unsupported XEMM accounting state")
        data = json.loads(state["payload"], object_hook=decode)
        self.closed_executor_ids.update(data["closed_ids"])
        self.realized_pnl_quote_total = data["realized"]
        self.realized_hedge_count = data["count"]
        for eid, info in data["pending"].items():
            if eid not in self.closed_executor_ids:
                info["accounting_only"] = True
                self.settling[eid] = info
                self.close_fills[eid] = data["fills"][eid]
        self._accounting_order_cycles.update(data.get("order_cycles", {}))
        self._processed_close_fills.update(tuple(key) for key in data["fill_ids"])
        for oid, ref, estimate, details in data.get("pending_fees", []):
            if self._accounting_order_cycles.get(oid) not in self.settling:
                continue
            self._estimated_close_fees[(oid, ref)] = estimate
            if details is not None:
                self._unconverted_close_fees[(oid, ref)] = details

    def _accounting_cycle_for_order(self, oid):
        return self.close_order_index.get(oid, {}).get("eid", self._accounting_order_cycles.get(oid))

    @property
    def accounting_blocks_entry(self) -> bool:
        return self._accounting_write_failed or self._accounting_write is not None

    @property
    def has_unrecoverable_close_fees(self) -> bool:
        return any(key not in self._unconverted_close_fees for key in self._estimated_close_fees)

    def _finish_accounting_write(self):
        if self._accounting_write is None:
            return True
        future, state, finalization = self._accounting_write
        if not future.done():
            return False
        self._accounting_write = None
        try:
            future.result()
        except Exception:
            self._accounting_write_failed = True
            self.logger.exception("[ACCOUNTING] Ledger write failed. Pending cycles retained for retry.")
        else:
            self._accounting_write_failed = False
            self._last_saved_accounting_state = state
            if finalization is not None:
                self._apply_finalization(*finalization)
        return True

    def _queue_accounting_write(self, state, finalization=None):
        # Only the immutable snapshot crosses to the worker. Apply ledger changes
        # on the event loop after commit and keep at most one write outstanding.
        future = asyncio.get_running_loop().run_in_executor(None, self.persist_accounting, state)
        self._accounting_write = (future, state, finalization)

    async def save_accounting_on_stop(self):
        if self._accounting_write is not None:
            await asyncio.gather(asyncio.shield(self._accounting_write[0]), return_exceptions=True)
            self._finish_accounting_write()
        state = self.tracking_states
        await asyncio.to_thread(self.persist_accounting, state)
        self._accounting_write_failed = False

    def persist_accounting(self, state=None):
        recorder = self._accounting_recorder
        if recorder is not None:
            with recorder._sql_manager.get_new_session() as session, session.begin():
                recorder.save_market_states(recorder._config_file_path, self, session, tracking_state=state)

    def _order_reserved(self, oid, idx) -> Decimal:
        if not idx["terminal"]:
            return max(Decimal("0"), idx["amount"] - idx["filled"])
        tracked = self._tracked_order(idx, oid)
        executed = Decimal(str(getattr(tracked, "executed_amount_base", idx["filled"])))
        return max(Decimal("0"), executed - idx["filled"])

    def _live_orders(self, eid, leg=None):
        return [(oid, idx) for oid, idx in self.close_order_index.items()
                if idx["eid"] == eid and (leg is None or idx["leg"] == leg)
                and (not idx["terminal"] or self._order_reserved(oid, idx) > 0)]

    def _close_validation_context(self, cn, pair):
        connector = self.connectors[cn]
        rule = connector.trading_rules.get(venue_pair(cn, pair))
        supported = getattr(connector, "supported_order_types", None)
        context = getattr(type(connector), "order_validation_context", None)
        if context is not None:
            return context(rule, supported())
        return (
            *(getattr(rule, field, None) for field in (
                "min_order_size", "max_order_size", "min_notional_size",
                "min_base_amount_increment", "min_price_increment")),
            tuple(order_type.value for order_type in supported()) if supported else (),
        )

    def _register_close_order(self, oid, eid, leg, is_maker, amount, price, now, reason="EXIT"):
        if not oid:
            raise RuntimeError("Connector returned no close order id")
        info = self._all_hedges()[eid]
        cn = info["maker_cn"] if leg == "maker" else info["taker_cn"]
        self.close_order_index[str(oid)] = {
            "eid": eid, "leg": leg, "is_maker": is_maker, "cn": cn, "pair": info["pair"],
            "amount": amount, "price": price, "filled": Decimal("0"), "terminal": False,
            "ts": now, "reason": reason,
            "side": self._position_layout(info)[2 if leg == "maker" else 3].name,
        }
        if is_maker:
            self.pending_close_orders[str(oid)] = self.close_order_index[str(oid)]
            self.pending_close_eids.add(eid)

    def record_close_fill(self, order_id, price, amount, trade_type=None, fee_quote=None,
                          exchange_trade_id=None, timestamp=None, flush=True, trade_fee=None):
        oid = str(order_id)
        idx = self.close_order_index.get(oid)
        if idx is None:
            return
        p, quantity = Decimal(str(price)), Decimal(str(amount))
        if not p.is_finite() or not quantity.is_finite() or p <= 0 or quantity <= 0:
            raise ValueError("Invalid close fill")
        fill_ref = exchange_trade_id or f"{float(timestamp or 0)}:{p.normalize()}:{quantity.normalize()}"
        key = (oid, str(fill_ref))
        if (fee_quote is None and trade_fee is not None
                and (key not in self._processed_close_fills or key in self._estimated_close_fees)):
            self._unconverted_close_fees[key] = dict(
                leg=idx["leg"], pair=venue_pair(idx["cn"], idx["pair"]),
                price=p, amount=quantity, fee=trade_fee.to_json())
        if key in self._processed_close_fills:
            previous = self._estimated_close_fees.get(key)
            if previous is not None and fee_quote is not None:
                self._apply_actual_close_fee(key, idx["leg"], Decimal(str(fee_quote)))
            return
        info = self._all_hedges().get(idx["eid"], {})
        rates = info.get("fee_rates", ((self.config.maker_fee_pct, self.config.taker_fee_pct),) * 2)
        rate = rates[0 if idx["leg"] == "maker" else 1][0 if idx["is_maker"] else 1]
        fee = Decimal(str(fee_quote)) if fee_quote is not None else rate * p * quantity
        if not fee.is_finite():
            raise ValueError("Invalid close fee")
        self._processed_close_fills.add(key)
        if fee_quote is None:
            self._estimated_close_fees[key] = fee
        idx["filled"] += quantity
        totals = self.close_fills.setdefault(idx["eid"], {}).setdefault(
            idx["leg"], dict(base=Decimal("0"), notional=Decimal("0"), fee=Decimal("0")))
        totals["base"] += quantity
        totals["notional"] += p * quantity
        totals["fee"] += fee
        info = self._all_hedges().get(idx["eid"])
        self.exit_snapshots.pop(idx["eid"], None)
        if info is not None and totals["base"] > info.get(idx["leg"] + "_amount", info["amount"]):
            info["reconciliation_required"] = True
            self.logger.error(f"[CLOSE-RECONCILE] {info['pair']} excess {idx['leg']} close fills")
        if flush and not self.stopping and info is not None:
            self._balance_close(idx["eid"], info, float(timestamp or idx["ts"]))

    def _apply_actual_close_fee(self, key, leg, fee):
        if not fee.is_finite():
            raise ValueError("Invalid close fee")
        eid = self._accounting_cycle_for_order(key[0])
        self.close_fills[eid][leg]["fee"] += fee - self._estimated_close_fees[key]
        self._estimated_close_fees.pop(key)
        self._unconverted_close_fees.pop(key, None)

    def _retry_close_fee_conversions(self):
        for key, details in list(self._unconverted_close_fees.items()):
            if key not in self._estimated_close_fees:
                self._unconverted_close_fees.pop(key)
                continue
            fee = TradeFeeBase.from_json(details["fee"])
            try:
                amount = fee.fee_amount_in_token(
                    trading_pair=details["pair"], price=details["price"],
                    order_amount=details["amount"], token=details["pair"].rsplit("-", 1)[-1])
            except ValueError:
                continue  # The conversion rate is still unavailable.
            self._apply_actual_close_fee(key, details["leg"], amount)

    def _reconcile_close_orders(self, now):
        for oid, idx in list(self.close_order_index.items()):
            tracked = self._tracked_order(idx, oid)
            if tracked is None:
                continue  # Unknown is not cancelled, filled, or safe to resubmit.
            for fill in list(getattr(tracked, "order_fills", {}).values()):
                pair = venue_pair(idx["cn"], idx["pair"])
                _, quote = pair.rsplit("-", 1)
                try:
                    fee = fill.fee.fee_amount_in_token(
                        trading_pair=pair, price=fill.fill_price, order_amount=fill.fill_base_amount,
                        token=quote)
                except Exception:
                    fee = None
                    if not idx.get("fee_warning"):
                        self.logger.exception(f"[CLOSE-FEE] {idx['pair']} actual fee conversion pending")
                        idx["fee_warning"] = True
                self.record_close_fill(oid, fill.fill_price, fill.fill_base_amount,
                                       fee_quote=fee, exchange_trade_id=fill.trade_id,
                                       timestamp=fill.fill_timestamp, flush=False, trade_fee=fill.fee)
            tracker = getattr(self.connectors[idx["cn"]], "_order_tracker", None)
            if tracker is not None and oid in tracker.lost_orders and not idx.get("rest_terminal_confirmed"):
                idx["status_uncertain"] = True
                continue
            if idx.get("failure_pending") and not idx.get("rest_terminal_confirmed"):
                if tracked.is_failure or (tracker is not None and oid not in tracker.all_fillable_orders):
                    idx["status_uncertain"] = True
            if idx.get("status_uncertain") and not idx.get("rest_terminal_confirmed"):
                continue  # Dropping a lost record from the native cache is not exchange confirmation.
            if (idx.get("failure_pending") and tracker is not None
                    and oid in getattr(tracker, "active_orders", {})):
                continue  # Native OrderFailure is dispatched before the lost/cache transition finishes.
            if tracked.is_done and not idx["terminal"]:
                self._mark_close_terminal(oid, now, retry=not tracked.is_filled)
        for eid, info in self._all_hedges().items():
            info["missing_fill_data"] = any(
                idx["terminal"] and self._order_reserved(oid, idx) > 0
                for oid, idx in self.close_order_index.items() if idx["eid"] == eid
            )
            if (info.get("order_status_quarantine") and not info["missing_fill_data"]
                    and not any(idx.get("status_uncertain") and not idx.get("rest_terminal_confirmed")
                                for idx in self.close_order_index.values() if idx["eid"] == eid)
                    and all(self.close_fills.get(eid, {}).get(leg, {}).get("base", Decimal("0"))
                            <= info.get(leg + "_amount", info["amount"]) for leg in ("maker", "taker"))):
                info.pop("reconciliation_required", None)
                info.pop("order_status_quarantine", None)

    def _mark_close_terminal(self, oid, now, retry=False):
        idx = self.close_order_index.get(str(oid))
        if idx is None or idx["terminal"]:
            return
        idx["terminal"] = True
        self.pending_close_orders.pop(str(oid), None)
        eid = idx["eid"]
        if not any(i["is_maker"] for _, i in self._live_orders(eid)):
            self.pending_close_eids.discard(eid)
        info = self._all_hedges().get(eid)
        if info is None or not retry:
            return
        if idx["is_maker"]:
            info["requeue_count"] = info.get("requeue_count", 0) + 1
            if (info["requeue_count"] >= self.config.max_close_requeue_attempts
                    and not self.config.market_close_on_requeue_exhaustion):
                info["next_close_retry_ts"] = now + max(60, self.config.close_order_timeout_sec)
                info["requeue_count"] = 0
        else:
            info["market_retry_ts"] = now + 1

    def record_close_complete(self, order_id, now):
        self._reconcile_close_orders(now)
        idx = self.close_order_index.get(str(order_id))
        if idx and not idx.get("failure_pending"):
            idx["status_uncertain"] = False
            self._mark_close_terminal(str(order_id), now)

    def record_close_failure(self, order_id, now, event=None):
        idx = self.close_order_index.get(str(order_id))
        if idx is None:
            return
        tracked = self._tracked_order(idx, str(order_id))
        if (getattr(event, "failure_stage", None) == "validation" and tracked is not None
                and tracked.executed_amount_base == 0 and not tracked.order_fills):
            idx["rest_terminal_confirmed"] = True
            idx["status_uncertain"] = False
            info = self._all_hedges().get(idx["eid"])
            if info is not None:
                context = getattr(event, "validation_context", None)
                if context is None:
                    context = self._close_validation_context(idx["cn"], idx["pair"])
                info.setdefault("invalid_closes", {})[idx["leg"]] = (
                    idx["amount"], idx["price"], idx["is_maker"], context)
                self.logger.error(f"[CLOSE-INVALID] {idx['pair']} {idx['leg']} rejected before submission; "
                                  "native residual retained, unchanged retries blocked")
            self._mark_close_terminal(str(order_id), now)
            return
        # Bookkeeping and finality are reconciled outside the tracker callback.
        idx["failure_pending"] = True
        if not idx.get("rest_terminal_confirmed"):
            idx["status_uncertain"] = True
        self._tracked_order(idx, str(order_id))
        self.logger.warning(f"[CLOSE-FAIL] {idx['pair']} {idx['leg']} awaiting native classification")

    def _closed_amounts(self, eid):
        fills = self.close_fills.get(eid, {})
        return tuple(fills.get(leg, {}).get("base", Decimal("0")) for leg in ("maker", "taker"))

    def record_close_cancel(self, order_id, now):
        self._reconcile_close_orders(now)
        idx = self.close_order_index.get(str(order_id))
        if idx and not idx.get("failure_pending"):
            idx["status_uncertain"] = False
            self._mark_close_terminal(str(order_id), now, retry=True)

    def _reference_price(self, info, leg):
        _, _, maker_type, taker_type = self._position_layout(info)
        cn = info["maker_cn"] if leg == "maker" else info["taker_cn"]
        side = maker_type if leg == "maker" else taker_type
        try:
            price = Decimal(str(self.mdp.get_price_by_type(
                cn, venue_pair(cn, info["pair"]), PriceType.BestAsk if side == TradeType.BUY else PriceType.BestBid)))
            if price.is_finite() and price > 0:
                return price
        except Exception:
            pass
        # MARKET price is a connector formatting reference, not an execution limit.
        return Decimal(str(info[f"{leg}_entry"]))

    def _send_close(self, eid, info, leg, amount, now, price=None, reason="EXIT"):
        if info.get("reconciliation_required"):
            return None
        live = self._live_orders(eid, leg)
        if any(idx.get("status_uncertain") and not idx.get("rest_terminal_confirmed") for _, idx in live):
            return None
        reserved = sum((self._order_reserved(oid, idx) for oid, idx in live), Decimal("0"))
        amount = min(amount, self._remaining_leg_size(eid, info, leg)) - reserved
        if amount <= 0:
            return None
        cn = info["maker_cn"] if leg == "maker" else info["taker_cn"]
        connector = self.connectors[cn]
        native_pair = venue_pair(cn, info["pair"])
        quantized = connector.quantize_order_amount(native_pair, amount)
        rule = connector.trading_rules.get(native_pair)
        reference = price if price is not None else self._reference_price(info, leg)
        if (quantized <= 0 or quantized > amount or rule and (
                quantized < rule.min_order_size
                or quantized * reference < getattr(rule, "min_notional_size", Decimal("0")))):
            if not info.get("dust"):
                self.logger.warning(f"[CLOSE-DUST] {info['pair']} {leg} residual={amount}; retained for reconciliation")
            info["dust"] = True
            return None
        info.pop("dust", None)
        _, _, maker_type, taker_type = self._position_layout(info)
        side = maker_type if leg == "maker" else taker_type
        post_only = price is not None
        signature = (quantized, reference, post_only, self._close_validation_context(cn, info["pair"]))
        if info.get("invalid_closes", {}).get(leg) == signature:
            return None
        oid = (connector.buy if side == TradeType.BUY else connector.sell)(
            native_pair, quantized, price=reference,
            order_type=OrderType.LIMIT_MAKER if post_only else OrderType.MARKET,
            position_action=PositionAction.CLOSE)
        self._register_close_order(oid, eid, leg, post_only, quantized, reference, now, reason)
        info["last_close_ts"] = now
        info["exit_reason"] = reason
        self.logger.info(f"[CLOSE-SENT] {info['pair']} {leg} {reason} amount={quantized} oid={oid}")
        return oid

    def _balance_close(self, eid, info, now):
        if self.stopping or now < info.get("market_retry_ts", 0):
            return
        maker_left = self._remaining_leg_size(eid, info, "maker")
        taker_left = self._remaining_leg_size(eid, info, "taker")
        leg = "taker" if taker_left > maker_left else "maker"
        difference = abs(taker_left - maker_left)
        if difference > 0:
            # A live maker limit may still win a cancellation race. Do not submit
            # another order on that leg until its status is known.
            if leg == "maker" and self._live_orders(eid, "maker"):
                return
            try:
                self._send_close(eid, info, leg, difference, now, reason="RESIDUAL")
            except Exception:
                info["market_retry_ts"] = now + 1
                self.logger.exception(f"[CLOSE-RESIDUAL] {info['pair']} submission failed")

    def _move_to_settling(self, eid, now):
        info = self.completed_hedges.pop(eid, None)
        if info is not None:
            info["settle_ts"] = now
            self.settling[eid] = info

    def _try_settle(self, now, *, background=False):
        self._reconcile_close_orders(now)
        self._retry_close_fee_conversions()
        can_write = self._finish_accounting_write()
        defer_write = background and self._accounting_recorder is not None
        for eid, info in list(self._all_hedges().items()):
            complete = all(self._remaining_leg_size(eid, info, leg) == 0 for leg in ("maker", "taker"))
            unresolved_fees = any(self._accounting_cycle_for_order(oid) == eid
                                  for oid, _ in self._estimated_close_fees)
            if complete and not self._live_orders(eid) and not info.get("reconciliation_required") and not unresolved_fees:
                if not self.stopping and not info.get("accounting_only") and any(
                    self._get_pos_size(info[leg + "_cn"], info["pair"]) != 0 for leg in ("maker", "taker")
                ):
                    self._move_to_settling(eid, now)
                    continue
                if not can_write:
                    continue
                info.setdefault("finalized_ts", now)
                try:
                    quote_rates = self._quote_rates(info)
                except ValueError:
                    self._move_to_settling(eid, now)
                    if not defer_write:
                        self.persist_accounting()
                    continue
                if defer_write:
                    result = self._round_trip_projection(info, Decimal("0"), Decimal("0"), False, quote_rates)
                    self._queue_accounting_write(
                        self._finalized_accounting_state(eid, result["net"]), (eid, info, result, quote_rates))
                    can_write = False
                else:
                    self._finalize_realized(eid, info, quote_rates=quote_rates)
            elif now - info.get("settle_ts", info["created"]) > 2 * self.config.max_holding_time + 60:
                # Never synthesize fills or resend an order whose status is unknown.
                if any(now - idx["ts"] > 2 * self.config.max_holding_time + 60
                       for _, idx in self._live_orders(eid)):
                    if not info.get("reconciliation_required"):
                        info["order_status_quarantine"] = True
                    for _, idx in self._live_orders(eid):
                        if now - idx["ts"] > 2 * self.config.max_holding_time + 60:
                            idx["status_uncertain"] = True
                    info["reconciliation_required"] = True
                    self.quarantined_pairs.setdefault(info["pair"], now)
        if defer_write and can_write:
            state = self.tracking_states
            if self._last_saved_accounting_state != state and (self.settling or self._estimated_close_fees):
                self._queue_accounting_write(state)

    def _finalize_realized(self, eid, info, fallback=False, quote_rates=None):
        result = self._round_trip_projection(info, Decimal("0"), Decimal("0"), False, quote_rates)
        self.persist_accounting(self._finalized_accounting_state(eid, result["net"]))
        self._apply_finalization(eid, info, result, quote_rates)

    def _finalized_accounting_state(self, eid, net):
        # Commit the final ledger before releasing its in-memory fills and pending cycle.
        # A failed write leaves the cycle available for the next settlement attempt.
        import json
        state = self.tracking_states
        ledger = json.loads(state["payload"])
        ledger["realized"] = {"decimal": str(self.realized_pnl_quote_total + net)}
        ledger["count"] = self.realized_hedge_count + 1
        ledger["closed_ids"] = sorted(self.closed_executor_ids | {eid})
        ledger["pending"].pop(eid, None)
        ledger["fills"].pop(eid, None)
        settled_orders = {oid for oid, cycle in ledger["order_cycles"].items() if cycle == eid}
        ledger["order_cycles"] = {oid: cycle for oid, cycle in ledger["order_cycles"].items() if cycle != eid}
        ledger["fill_ids"] = [key for key in ledger["fill_ids"] if key[0] not in settled_orders]
        return {"version": state["version"], "payload": json.dumps(ledger)}

    def _apply_finalization(self, eid, info, result, quote_rates):
        self.realized_pnl_quote_total += result["net"]
        if self.config.max_cycle_loss_quote > 0 and result["net"] <= -self.config.max_cycle_loss_quote:
            self.entry_halt_reason = "cycle_loss_budget"
        self.realized_hedge_count += 1
        self.pair_reentry_after[info["pair"]] = info.get("finalized_ts", info["created"]) + self.config.pair_rotation_cooldown_sec
        self.exit_snapshots.pop(eid, None)
        self._last_snapshot_log.pop(eid, None)
        self.logger.info(f"[REALIZED] {info['pair']} eid={eid[:8]} net={result['net']:+.8f} USDT "
                         f"reason={info.get('exit_reason', 'PROFIT_LIMIT')} "
                         f"quote_to_usdt={quote_rates} [fills, fees incl.]")
        self.completed_hedges.pop(eid, None)
        self.settling.pop(eid, None)
        self.closed_executor_ids.add(eid)
        self.pending_close_eids.discard(eid)
        self.close_fail_counts.pop(eid, None)
        order_ids = ({oid for oid, idx in self.close_order_index.items() if idx["eid"] == eid}
                     | {oid for oid, cycle in self._accounting_order_cycles.items() if cycle == eid})
        for oid in order_ids:
            self._accounting_order_cycles.pop(oid, None)
            self.close_order_index.pop(oid, None)
            self.pending_close_orders.pop(oid, None)
        self._processed_close_fills.difference_update(
            {key for key in self._processed_close_fills if key[0] in order_ids})
        self.close_fills.pop(eid, None)
        # Later duplicates have no registered order and are ignored.

    def _depth_price(self, info, leg):
        amount = self._remaining_leg_size(info["eid"], info, leg)
        if amount == 0:
            return Decimal("0")
        cn = info[f"{leg}_cn"]
        connector = self.connectors[cn]
        if not connector.ready:
            raise ValueError("Connector not ready")
        _, _, maker_type, taker_type = self._position_layout(info)
        side = maker_type if leg == "maker" else taker_type
        result = self.mdp.get_order_book(cn, venue_pair(cn, info["pair"])).get_vwap_for_volume(
            side == TradeType.BUY, float(amount))
        price = Decimal(str(result.result_price))
        if not price.is_finite() or price <= 0 or Decimal(str(result.result_volume)) < amount:
            raise ValueError("Insufficient close depth")
        return price

    def unrealized_pnl_quote(self) -> Decimal:
        return self._mark_to_market_unrealized()

    def _mark_to_market_unrealized(self) -> Decimal:
        total = Decimal("0")
        for info in {**self.active_entries, **self._all_hedges()}.values():
            snapshot = self.exit_snapshots.get(info["eid"])
            if snapshot is None or not snapshot["valid"]:
                return Decimal("NaN")
            if time.perf_counter() - snapshot["captured_at"] > self.config.max_book_age_sec:
                return Decimal("NaN")
            total += snapshot["market"]["net"]
        return total

    def _exit_snapshot(self, info, now):
        snapshot = dict(valid=False, reason="", captured_at=time.perf_counter(), timestamp=now)
        try:
            ages = tuple(self.spread_engine.book_age(info[leg + "_cn"], info["pair"])
                         for leg in ("maker", "taker"))
            snapshot["book_ages"] = ages
            if any(age > self.config.max_book_age_sec for age in ages):
                raise ValueError("STALE_BOOK")
            rates = tuple(self.spread_engine.fee_rates(info[leg + "_cn"], info["pair"])
                          for leg in ("maker", "taker"))
            if any(rate is None for rate in rates):
                raise ValueError("ACCOUNT_FEES_UNAVAILABLE")
            if any(self.close_order_index.get(oid, {}).get("eid") == info["eid"]
                   for oid, _ in self._estimated_close_fees):
                raise ValueError("ACTUAL_FILL_FEES_PENDING")
            info["fee_rates"] = rates
            quote_rates = self._quote_rates(info)
            maker_px, taker_px = self._depth_price(info, "maker"), self._depth_price(info, "taker")
            maker_usdt, taker_usdt = maker_px * quote_rates[0], taker_px * quote_rates[1]
            target_pct, guarded = self._exit_target(info, now)
            basis = info["amount"] * info["maker_entry"] * quote_rates[0]
            goal = max(self.config.min_close_profit_quote, target_pct * basis)
            snapshot.update(valid=True, maker_price=maker_px, taker_price=taker_px,
                            maker_remaining=self._remaining_leg_size(info["eid"], info, "maker"),
                            taker_remaining=self._remaining_leg_size(info["eid"], info, "taker"),
                            reserved=tuple(sum((self._order_reserved(oid, idx)
                                               for oid, idx in self._live_orders(info["eid"], leg)), Decimal("0"))
                                           for leg in ("maker", "taker")),
                            fee_rates=rates, quote_rates=quote_rates, goal=goal, target_pct=goal / basis, guarded=guarded,
                            paid_close_fees=self._projection_fills(info, quote_rates)["paid_close_fees"],
                            projected_close_fees=(self._remaining_leg_size(info["eid"], info, "maker") * maker_usdt * rates[0][1]
                                                  + self._remaining_leg_size(info["eid"], info, "taker") * taker_usdt * rates[1][1]),
                            close_slippage_reserve=self.config.slippage_buffer_pct * (
                                self._remaining_leg_size(info["eid"], info, "maker") * maker_usdt
                                + self._remaining_leg_size(info["eid"], info, "taker") * taker_usdt),
                            market=self._round_trip_projection(info, maker_px, taker_px, False, quote_rates))
        except Exception as exc:
            snapshot["reason"] = str(exc)
        if "market" in snapshot:
            snapshot["market"] = MappingProxyType(snapshot["market"])
        snapshot = MappingProxyType(snapshot)
        self.exit_snapshots[info["eid"]] = snapshot
        if now - self._last_snapshot_log.get(info["eid"], -float("inf")) >= 1:
            self._last_snapshot_log[info["eid"]] = now
            self.logger.info(f"[EXIT-QUOTE] {info['pair']} eid={info['eid'][:8]} snapshot={snapshot}")
        return snapshot

    # --------------------------------------------------- lead-lag close gate

    def record_mids(self, now: float) -> None:
        """Append current maker/taker mids for every open-hedge pair to the rolling
        history (trimmed to the lookback window). Cheap; call once per tick."""
        if not self.config.close_leadlag_gate_enabled:
            return
        lookback = float(self.config.close_leadlag_lookback_sec)
        keys = {
            (info["pair"], info["maker_cn"], info["taker_cn"])
            for info in self.completed_hedges.values()
        }
        for pair, maker_cn, taker_cn in keys:
            try:
                m_mid = self.mdp.get_price_by_type(maker_cn, venue_pair(maker_cn, pair), PriceType.MidPrice)
                t_mid = self.mdp.get_price_by_type(taker_cn, venue_pair(taker_cn, pair), PriceType.MidPrice)
            except Exception:
                continue
            if m_mid is None or t_mid is None or m_mid <= 0 or t_mid <= 0:
                continue
            key = (pair, maker_cn, taker_cn)
            buf = self._mid_hist.setdefault(key, deque())
            buf.append((now, float(m_mid), float(t_mid)))
            cutoff = now - lookback * 2.0          # keep a little extra
            while buf and buf[0][0] < cutoff:
                buf.popleft()
        # drop history for pairs with no open hedge
        for key in list(self._mid_hist.keys()):
            if key not in keys:
                self._mid_hist.pop(key, None)

    def _leadlag_gate_ok(
        self, pair: str, maker_side_pos: str, now: float,
        maker_cn: Optional[str] = None, taker_cn: Optional[str] = None,
    ) -> bool:
        """True if the lagging maker venue is mid-catch-up to the leading taker venue,
        in the direction that makes the maker close-limit fill non-adversely.

        gap = t_lead - m_lag over the lookback (t_=taker LEADS, m_=maker LAGS).
        LONG-maker close (SELL limit, wants maker UP): require gap <= -eps  (maker has
            already outpaced taker = executing its delayed up-move while taker sits).
        SHORT-maker close (BUY limit, wants maker DOWN): require gap >= +eps.
        Returns True (pass-through) when the gate is disabled. Returns False when there
        is not enough history yet (forces another tick; max_hold still bounds it)."""
        if not self.config.close_leadlag_gate_enabled:
            return True
        maker_cn = maker_cn or self.config.maker_connector
        taker_cn = taker_cn or self.config.taker_connector
        buf = self._mid_hist.get((pair, maker_cn, taker_cn))
        lookback = float(self.config.close_leadlag_lookback_sec)
        if not buf or (now - buf[0][0]) < lookback * 0.5:
            return False
        # oldest sample within the lookback window
        ref = None
        for (ts0, m0, t0) in buf:
            if now - ts0 <= lookback:
                ref = (ts0, m0, t0)
                break
        if ref is None:
            return False
        _, m0, t0 = ref
        m_now, t_now = buf[-1][1], buf[-1][2]
        if m0 <= 0 or t0 <= 0:
            return False
        t_lead = (t_now - t0) / t0
        m_lag = (m_now - m0) / m0
        gap = t_lead - m_lag
        eps = float(self.config.close_leadlag_eps)
        if maker_side_pos == "LONG":
            return gap <= -eps
        return gap >= eps

    def register_completed_hedges(self, executors, now):
        self.active_entries = {}
        for e in executors:
            eid = str(e.id)
            if eid in self.closed_executor_ids:
                continue
            ci = e.custom_info or {}
            default_amount = ci.get("hedged_amount_base", e.config.order_amount
                                    if getattr(e, "close_type", None) == CloseType.COMPLETED else 0)
            maker_amount = Decimal(str(ci.get("maker_filled_base", default_amount) or 0))
            taker_amount = Decimal(str(ci.get("taker_filled_base", default_amount) or 0))
            if max(maker_amount, taker_amount) <= 0:
                continue
            maker_avg = Decimal(str(ci.get("maker_avg_fill_price", 0) or 0))
            taker_avg = Decimal(str(ci.get("taker_avg_fill_price", 0) or 0))
            if (maker_amount > 0 and (not maker_avg.is_finite() or maker_avg <= 0)
                    or taker_amount > 0 and (not taker_avg.is_finite() or taker_avg <= 0)):
                market = e.config.buying_market
                self.quarantined_pairs.setdefault(scanner_pair(market.connector_name, market.trading_pair), now)
                self.logger.error(f"[CLOSE-RECONCILE] eid={eid[:8]} missing actual entry fill prices")
                continue
            maker_avg = maker_avg if maker_amount > 0 else taker_avg
            taker_avg = taker_avg if taker_amount > 0 else maker_avg

            buy_cn = e.config.buying_market.connector_name
            pair = scanner_pair(buy_cn, e.config.buying_market.trading_pair)
            sell_cn = e.config.selling_market.connector_name
            maker_side = e.config.maker_side
            maker_cn = str(ci.get("maker_connector") or (
                buy_cn if maker_side == TradeType.BUY else sell_cn
            ))
            taker_cn = str(ci.get("taker_connector") or (
                sell_cn if maker_side == TradeType.BUY else buy_cn
            ))
            amount = maker_amount if maker_amount > 0 else taker_amount
            entry_created = float(getattr(e.config, "timestamp", 0) or 0)

            long_cn = buy_cn
            short_cn = sell_cn
            if maker_side == TradeType.BUY:
                long_entry, short_entry = maker_avg, taker_avg
            else:
                long_entry, short_entry = taker_avg, maker_avg

            info = {
                "eid": eid, "pair": pair, "amount": amount, "created": now,
                "maker_amount": maker_amount, "taker_amount": taker_amount,
                "entry_created": entry_created,
                "maker_cn": maker_cn, "taker_cn": taker_cn,
                "maker_side": maker_side,
                "maker_entry": maker_avg, "taker_entry": taker_avg,
                "entry_fee_quote": Decimal(str(ci.get("entry_fee_quote", 0) or 0)),
                "long_cn": long_cn, "long_entry": long_entry,
                "short_cn": short_cn, "short_entry": short_entry,
                "requeue_count": 0,
            }
            if "maker_entry_fee" in ci and "taker_entry_fee" in ci:
                info.update(maker_entry_fee=Decimal(str(ci["maker_entry_fee"])),
                            taker_entry_fee=Decimal(str(ci["taker_entry_fee"])))
            if e.is_done:
                existing = self._all_hedges().get(eid)
                if existing is not None:
                    # REST replay may recover entry fills after an executor had stopped.
                    if (maker_amount >= existing.get("maker_amount", existing["amount"])
                            and taker_amount >= existing.get("taker_amount", existing["amount"])):
                        existing.update({key: value for key, value in info.items()
                                         if key not in ("created", "requeue_count")})
                    continue
                if eid in self.entry_risk_exit_ids:
                    info["force_reason"] = "LOSS_BUDGET"
                self.completed_hedges[eid] = info
            else:
                self.active_entries[eid] = info

    def monitor_active_entry_risk(self, now):
        for eid, info in self.active_entries.items():
            snapshot = self._exit_snapshot(info, now)
            if not snapshot["valid"]:
                continue
            market = snapshot["market"]
            if ((self.config.max_cycle_loss_quote > 0 and market["net"] <= -self.config.max_cycle_loss_quote)
                    or (self.config.max_close_loss_pct > 0 and market["net_pct"] <= -self.config.max_close_loss_pct)):
                self.entry_halt_reason = "cycle_loss_budget"
                self.entry_risk_exit_ids.add(eid)

    def _exit_target(self, info, now):
        target = self.config.min_close_profit_pct
        if not self.config.funding_carry_enabled:
            return target, False
        pair, long_cn, short_cn = info["pair"], info["long_cn"], info["short_cn"]
        carry = self.funding_carry.carry_bps(pair, long_cn, short_cn)
        health = self.funding_carry.margin_health(pair, info["maker_cn"], info["taker_cn"])
        floor = self.funding_carry.exit_floor_bps(health, carry) / Decimal("10000")
        urgent = carry <= self.config.funding_urgent_carry_bps or health <= self.config.funding_margin_floor_pct
        guarded = self.funding_carry.positive_settlement_imminent(pair, long_cn, short_cn, now) and not urgent
        return (floor if urgent else max(target, floor)), guarded

    def _cancel_close(self, oid, idx):
        if idx.get("cancel_requested"):
            return
        try:
            cn = idx["cn"]
            self.connectors[cn].cancel(venue_pair(cn, idx["pair"]), oid)
            idx["cancel_requested"] = True
        except Exception:
            self.logger.exception(f"[CLOSE-CANCEL] {idx['pair']} cancellation request failed")

    def close_hedges_by_executable_pnl(self, executors, now, tick_shift=1):
        self.register_completed_hedges(executors, now)
        self.monitor_active_entry_risk(now)
        self._try_settle(now, background=True)
        for eid, info in list(self._all_hedges().items()):
            if self.stopping:
                continue
            self._balance_close(eid, info, now)
            if info.get("reconciliation_required"):
                continue
            maker_left = self._remaining_leg_size(eid, info, "maker")
            taker_left = self._remaining_leg_size(eid, info, "taker")
            if maker_left == 0 and taker_left == 0:
                continue
            if (info.get("force_reason") == "PROFIT_MARKET" and not self._live_orders(eid)
                    and self._closed_amounts(eid) == info.get("market_attempt_start", (Decimal("0"), Decimal("0")))):
                # Both market orders may be rejected without a single fill.
                # With no execution in progress, a new attempt needs a new profit check.
                info.pop("force_reason")
                info.pop("market_attempt_start", None)
            if info.get("force_reason"):
                self._exit_snapshot(info, now)
                for leg in ("maker", "taker"):
                    if not self._live_orders(eid, leg) and now >= info.get("market_retry_ts", 0):
                        self._send_close(eid, info, leg, self._remaining_leg_size(eid, info, leg), now,
                                         reason=info["force_reason"])
                continue
            live_maker = [(oid, idx) for oid, idx in self._live_orders(eid, "maker") if idx["is_maker"]]
            snapshot = self._exit_snapshot(info, now)
            held = now - info["created"]
            force = (self.config.force_market_close_on_timeout and held >= self.config.max_holding_time
                     or self.config.market_close_on_requeue_exhaustion
                     and info["requeue_count"] >= self.config.max_close_requeue_attempts)
            if not snapshot["valid"] and not force:
                for oid, idx in live_maker:
                    self._cancel_close(oid, idx)
                continue
            market = snapshot.get("market")
            loss_quote = self.config.max_cycle_loss_quote
            loss_pct = self.config.max_close_loss_pct
            force = force or (snapshot["valid"] and (
                loss_quote > 0 and market["net"] <= -loss_quote
                or loss_pct > 0 and market["net_pct"] <= -loss_pct))
            profitable = (snapshot["valid"] and self.config.profit_market_close_enabled and not snapshot["guarded"]
                          and held >= self.config.min_holding_time and market["net"] >= snapshot["goal"])
            if force or profitable:
                info["market_exit_intent"] = "LOSS_BUDGET" if force else "PROFIT_MARKET"
                if force:
                    self.entry_halt_reason = "cycle_loss_budget"
                for oid, idx in live_maker:
                    self._cancel_close(oid, idx)
                # Cancellation acceptance is not confirmation. Reprice after its event.
                if self._live_orders(eid) or maker_left != taker_left:
                    continue
                reason = info.pop("market_exit_intent")
                info["market_attempt_start"] = self._closed_amounts(eid)
                sent = False
                for leg in ("maker", "taker"):
                    try:
                        sent |= bool(self._send_close(eid, info, leg,
                                     self._remaining_leg_size(eid, info, leg), now, reason=reason))
                    except Exception:
                        self.logger.exception(f"[CLOSE-ERROR] {info['pair']} {leg} remains managed")
                if sent:
                    # Once one market order is live, finish the two-leg operation.
                    info["force_reason"] = reason
                    self._move_to_settling(eid, now)
                continue
            info.pop("market_exit_intent", None)
            target, guarded = snapshot["target_pct"], snapshot["guarded"]
            taker_exit = snapshot["taker_price"]
            for oid, idx in live_maker:
                projected = self._round_trip_projection(info, idx["price"], taker_exit, True)
                if guarded or projected["net"] < snapshot["goal"]:
                    self._cancel_close(oid, idx)
            if self._live_orders(eid) or maker_left != taker_left:
                continue
            if now < info.get("next_close_retry_ts", 0) or now - info["created"] < self.config.min_holding_time:
                continue
            try:
                if guarded or not self._leadlag_gate_ok(info["pair"], self._position_layout(info)[0], now,
                                                        info["maker_cn"], info["taker_cn"]):
                    continue
                cn, pair = info["maker_cn"], info["pair"]
                native_pair = venue_pair(cn, pair)
                quote_rates = snapshot["quote_rates"]
                maker_rate, taker_rate = quote_rates
                is_long = info["maker_side"] == TradeType.BUY
                touch = Decimal(str(self.mdp.get_price_by_type(
                    cn, native_pair, PriceType.BestAsk if is_long else PriceType.BestBid)))
                if not touch.is_finite() or touch <= 0:
                    continue
                if self._round_trip_projection(info, touch, taker_exit, True, quote_rates)["net_pct"] < target:
                    continue
                required = maker_exit_for_target(
                    amount=info["amount"], maker_entry=info["maker_entry"] * maker_rate,
                    taker_entry=info["taker_entry"] * taker_rate, taker_exit=taker_exit * taker_rate,
                    maker_is_long=is_long, entry_fee=self._entry_fee_usdt(info, quote_rates),
                    maker_exit_fee_rate=snapshot["fee_rates"][0][0],
                    taker_exit_cost_rate=snapshot["fee_rates"][1][1] + self.config.slippage_buffer_pct,
                    target_net_pct=target, **self._projection_fills(info, quote_rates)) / maker_rate
                side = TradeType.SELL if is_long else TradeType.BUY
                price = self.spread_engine.tick_adjusted_price(cn, pair, required, side,
                                                               connectors=self.connectors, ticks=tick_shift)
                price = max(price, touch) if is_long else min(price, touch)
                connector = self.connectors[cn]
                quantum = connector.get_order_price_quantum(native_pair, price)
                if is_long:
                    price = (price / quantum).to_integral_value(rounding=ROUND_CEILING) * quantum
                else:
                    price = connector.quantize_order_price(native_pair, price)
                if self._round_trip_projection(info, price, taker_exit, True, quote_rates)["net_pct"] < target:
                    continue
                limit_snapshot = dict(snapshot, limit_price=price, limit=MappingProxyType(
                    self._round_trip_projection(info, price, taker_exit, True, quote_rates)))
                self.exit_snapshots[eid] = MappingProxyType(limit_snapshot)
                self._send_close(eid, info, "maker", maker_left, now, price=price, reason="PROFIT_LIMIT")
            except Exception:
                info["next_close_retry_ts"] = now + 1
                self.logger.exception(f"[CLOSE-ERROR] {info['pair']} remains managed")

    def monitor_and_cancel_stale_close_orders(self, now):
        timeout = self.config.close_order_timeout_sec
        for oid, idx in list(self.pending_close_orders.items()):
            if timeout > 0 and now - idx["ts"] >= timeout:
                self._cancel_close(oid, idx)

    def force_close_all(self, now):
        self.stopping = True
        self._try_settle(now, background=True)
        for eid, info in list(self._all_hedges().items()):
            for leg in ("maker", "taker"):
                if not self._live_orders(eid, leg):
                    self._send_close(eid, info, leg, self._remaining_leg_size(eid, info, leg), now, reason="STOP")
            self._move_to_settling(eid, now)

    # --------------------------------------------------- hanging hedge monitor

    def monitor_hanging_hedges(self, executors, now: float) -> None:
        alert_th = max(1, int(self.config.hanging_hedge_alert_sec))
        hard_th = int(self.config.hanging_hedge_hard_timeout_sec or 0)
        live_ids: Set[str] = set()

        from hummingbot.strategy_v2.models.base import RunnableStatus

        for e in executors:
            status = getattr(e, "status", None)
            if status != RunnableStatus.SHUTTING_DOWN:
                continue
            live_ids.add(e.id)
            since = self.executor_shutting_down_since.get(e.id)
            if since is None:
                self.executor_shutting_down_since[e.id] = now
                continue
            elapsed = now - since
            market = e.config.buying_market
            pair = scanner_pair(market.connector_name, market.trading_pair)
            side = e.config.maker_side.name
            filled = self._filled_notional(e)

            if elapsed >= alert_th and e.id not in self.hanging_hedge_executor_ids:
                self.hanging_hedge_executor_ids.add(e.id)
                self.logger.critical(
                    f"[HANGING HEDGE] executor={e.id[:8]} {pair} maker={side} "
                    f"in SHUTTING_DOWN for {elapsed:.0f}s - maker filled "
                    f"~${filled:.2f} but taker hedge not done. "
                    f"Inspect taker connector and close position manually if needed."
                )

            if (
                hard_th > 0
                and elapsed >= hard_th
                and e.id not in self.quarantined_executor_ids
            ):
                self.quarantined_executor_ids.add(e.id)
                self.quarantine_pair(pair, e, elapsed, now)

        stale = [eid for eid in self.executor_shutting_down_since if eid not in live_ids]
        for eid in stale:
            self.executor_shutting_down_since.pop(eid, None)
            self.hanging_hedge_executor_ids.discard(eid)
            self.quarantined_executor_ids.discard(eid)

    def quarantine_pair(self, pair: str, executor, elapsed: float, now: float) -> None:
        if pair not in self.quarantined_pairs:
            self.quarantined_pairs[pair] = now
            self.logger.critical(
                f"[QUARANTINE] {pair} executor={executor.id[:8]} stuck "
                f"{elapsed:.0f}s > hard_timeout "
                f"{self.config.hanging_hedge_hard_timeout_sec}s. "
                f"NEW orders on this pair are disabled until restart."
            )

        self.quarantine_events.append(now)
        self.quarantine_events = [t for t in self.quarantine_events if now - t <= 3600]

        max_q = int(self.config.max_quarantines_per_hour or 0)
        if max_q > 0 and len(self.quarantine_events) >= max_q:
            return True  # signal kill-switch
        return False

    # --------------------------------------------------- helpers

    @staticmethod
    def executor_has_filled(e) -> bool:
        filled_qte = getattr(e, "filled_amount_quote", None) or Decimal("0")
        if filled_qte > 0:
            return True
        if getattr(e, "close_type", None) == CloseType.COMPLETED:
            return True
        return False

    @staticmethod
    def filled_notional(e) -> Decimal:
        info = getattr(e, "custom_info", None) or {}
        v = info.get("maker_filled_notional_usdt", getattr(e, "filled_amount_quote", None)) or Decimal("0")
        v = Decimal(str(v))
        return v if v.is_finite() and v > 0 else Decimal("0")

    # alias for backward compat within this class
    def _filled_notional(self, e) -> Decimal:
        return self.filled_notional(e)
