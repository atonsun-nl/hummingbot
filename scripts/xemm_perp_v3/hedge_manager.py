"""
XEMM Perp Tiered Scanner v3 — Hedge Manager.

Closing completed hedges with LIMIT/MARKET orders, monitoring
hanging hedges, quarantine management, stale order cancellation.
"""

import logging
from collections import deque
from decimal import Decimal
from typing import Deque, Dict, List, Optional, Set, Tuple

from hummingbot.core.data_type.common import OrderType, PositionAction, PriceType, TradeType
from hummingbot.strategy_v2.models.executors import CloseType

from .config import XEMMPerpTieredScannerConfig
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

        self.completed_hedges: Dict[str, Dict] = {}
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
        self.taker_close_sent: Dict[str, float] = {}    # eid -> ts of last taker mkt close

        # --- lead-lag gate: rolling (ts, m_mid, t_mid) history per pair ----------
        # Used to post the close limit only when the lagging maker venue is
        # mid-catch-up to the leading taker venue (non-adverse fill). Fed by
        # record_mids() each tick from on_tick.
        self._mid_hist: Dict[str, Deque[Tuple[float, float, float]]] = {}

        self.executor_shutting_down_since: Dict[str, float] = {}
        self.hanging_hedge_executor_ids: Set[str] = set()
        self.quarantined_pairs: Dict[str, float] = {}
        self.quarantined_executor_ids: Set[str] = set()
        self.quarantine_events: List[float] = []

    # --------------------------------------------------- completed hedge closer

    def _get_pos_size(self, cn: str, pair: str, side: str = None) -> float:
        """
        Get absolute position size from connector's account_positions.
        In HEDGE mode, keys are like 'RAVE-USDTLONG' / 'RAVE-USDTSHORT'.
        In ONEWAY mode, keys are just 'RAVE-USDT'.
        get_position(pair) crashes in HEDGE mode when side=None (None.name),
        so we read account_positions directly like PositionAuditor does.
        """
        connector = self.connectors.get(cn)
        if not connector or not hasattr(connector, "account_positions"):
            return 0.0
        total = 0.0
        for key, pos in connector.account_positions.items():
            if side:
                if key == pair + side:
                    total += abs(float(pos.amount))
            else:
                if key == pair or (key.startswith(pair) and key[len(pair):] in ("LONG", "SHORT")):
                    total += abs(float(pos.amount))
        return total

    # ----------------------------------------------- close-fill PnL accounting

    def _register_close_order(self, oid, eid: str, leg: str, is_maker: bool) -> None:
        """Link a close order id to its hedge + leg so its fills can be captured."""
        if oid:
            self.close_order_index[str(oid)] = {"eid": eid, "leg": leg, "is_maker": is_maker}

    def record_close_fill(self, order_id, price, amount, trade_type=None, fee_quote=None) -> None:
        """Called from the strategy's did_fill_order for our close orders only.

        Accumulates per-leg filled notional/base + the fee. Prefers the fee the
        exchange actually charged (fee_quote); the maker/taker rate estimate is
        only a fallback, and it silently understates cost whenever a limit order
        crossed the book. Non-close (entry/executor) fills are ignored.
        """
        idx = self.close_order_index.get(str(order_id))
        if not idx:
            return
        try:
            p = float(price); a = float(amount)
        except Exception:
            return
        if p <= 0 or a <= 0:
            return
        if fee_quote is not None:
            try:
                fee = float(fee_quote)
            except Exception:
                fee = float(self.config.taker_fee_pct) * p * a
        else:
            rate = float(self.config.maker_fee_pct if idx["is_maker"] else self.config.taker_fee_pct)
            fee = rate * p * a
        legd = self.close_fills.setdefault(idx["eid"], {}).setdefault(
            idx["leg"], {"base": 0.0, "notional": 0.0, "fee": 0.0}
        )
        legd["base"] += a
        legd["notional"] += p * a
        legd["fee"] += fee

    def _move_to_settling(self, eid: str, now: float) -> None:
        """Close fully initiated: stop trading this hedge, await flat, then realize."""
        info = self.completed_hedges.get(eid)
        if info is not None and eid not in self.settling:
            info["settle_ts"] = now
            self.settling[eid] = info
        self.closed_executor_ids.add(eid)
        self.completed_hedges.pop(eid, None)
        self.pending_close_eids.discard(eid)
        self.close_fail_counts.pop(eid, None)

    def _try_settle(self, now: float) -> None:
        """Finalize realized PnL for any settling hedge whose positions are flat."""
        maker_cn = self.config.maker_connector
        taker_cn = self.config.taker_connector
        for eid in list(self.settling.keys()):
            info = self.settling[eid]
            pair = info["pair"]
            if info["long_cn"] == maker_cn:
                maker_side_pos, taker_side_pos = "LONG", "SHORT"
            else:
                maker_side_pos, taker_side_pos = "SHORT", "LONG"
            maker_sz = self._get_pos_size(maker_cn, pair, maker_side_pos)
            taker_sz = self._get_pos_size(taker_cn, pair, taker_side_pos)
            flat = maker_sz < 1e-6 and taker_sz < 1e-6
            # Safety valve: never leak a settling entry if a leg never reports flat.
            timed_out = now - info.get("settle_ts", now) >= (2 * float(self.config.max_holding_time) + 60)
            if flat or timed_out:
                self._finalize_realized(eid, info, fallback=not flat)

    def _finalize_realized(self, eid: str, info: Dict, fallback: bool = False) -> None:
        amount = float(info["amount"])
        long_entry = float(info["long_entry"])
        short_entry = float(info["short_entry"])
        long_cn, short_cn = info["long_cn"], info["short_cn"]
        maker_cn = self.config.maker_connector
        long_is_maker = (long_cn == maker_cn)
        pair = info["pair"]

        # Market fallbacks if a close fill wasn't captured (e.g. closed externally):
        # long leg exits by SELL -> its venue bid; short leg exits by BUY -> its ask.
        def _mark(cn, price_type):
            try:
                p = self.mdp.get_price_by_type(cn, pair, price_type)
                return float(p) if p and p > 0 else None
            except Exception:
                return None

        long_fb = _mark(long_cn, PriceType.BestBid)
        short_fb = _mark(short_cn, PriceType.BestAsk)
        fills = self.close_fills.get(eid, {})
        long_leg = "maker" if long_is_maker else "taker"
        short_leg = "taker" if long_is_maker else "maker"

        def leg_close(leg, fb):
            d = fills.get(leg)
            if d and d["base"] > 1e-12:
                return d["notional"] / d["base"], d["fee"], True
            return (fb if fb is not None else 0.0), 0.0, False

        long_close, long_fee, long_ok = leg_close(long_leg, long_fb)
        short_close, short_fee, short_ok = leg_close(short_leg, short_fb)

        gross = amount * ((long_close - long_entry) + (short_entry - short_close))
        close_fees = long_fee + short_fee
        maker_entry = long_entry if long_is_maker else short_entry
        taker_entry = short_entry if long_is_maker else long_entry
        entry_fees = (
            float(self.config.maker_fee_pct) * amount * maker_entry
            + float(self.config.taker_fee_pct) * amount * taker_entry
        )
        realized = gross - close_fees - entry_fees

        self.realized_pnl_quote_total += Decimal(str(realized))
        self.realized_hedge_count += 1

        note = ""
        if not (long_ok and short_ok):
            note = " (partial close-fill data, market-marked)"
        if fallback:
            note += " [TIMEOUT-FALLBACK]"
        self.logger.info(
            f"[REALIZED] {pair} eid={eid[:8]} net={realized:+.4f} USDT "
            f"(gross={gross:+.4f} close_fee={close_fees:.4f} entry_fee={entry_fees:.4f}) "
            f"long {long_entry:.5f}->{long_close:.5f} short {short_entry:.5f}->{short_close:.5f}"
            f"{note} | running={float(self.realized_pnl_quote_total):+.4f} "
            f"over {self.realized_hedge_count} hedges"
        )

        # cleanup
        self.settling.pop(eid, None)
        self.close_fills.pop(eid, None)
        self.taker_close_sent.pop(eid, None)
        for oid in [o for o, v in self.close_order_index.items() if v["eid"] == eid]:
            self.close_order_index.pop(oid, None)

    def unrealized_pnl_quote(self) -> Decimal:
        """MTM PnL of still-open hedges.

        Authoritative path: sum exchange-reported unrealized_pnl across positions on
        our maker+taker connectors whose pair has an open/settling hedge. Falls back
        to an executable mark-to-market if connectors don't expose unrealized_pnl.
        """
        open_pairs = {info["pair"] for info in self.completed_hedges.values()}
        open_pairs |= {info["pair"] for info in self.settling.values()}
        if not open_pairs:
            return Decimal("0")
        total = Decimal("0")
        got = False
        for cn in (self.config.maker_connector, self.config.taker_connector):
            conn = self.connectors.get(cn)
            if not conn or not hasattr(conn, "account_positions"):
                continue
            for key, pos in conn.account_positions.items():
                if not any(key == p or key.startswith(p) for p in open_pairs):
                    continue
                up = getattr(pos, "unrealized_pnl", None)
                if up is None:
                    continue
                try:
                    up = Decimal(str(up))
                    notional = abs(Decimal(str(pos.amount))) * Decimal(str(pos.entry_price))
                except Exception:
                    continue
                # A hedged leg cannot plausibly be down more than its own notional;
                # a value that large means the connector reported garbage, so drop
                # the whole exchange path rather than halt on a bogus drawdown.
                if notional > 0 and abs(up) > notional:
                    self.logger.warning(
                        f"[PNL] Implausible unrealized_pnl {up} from {cn} {key} "
                        f"(notional {notional:.2f}); falling back to mark-to-market."
                    )
                    return self._mark_to_market_unrealized()
                total += up
                got = True
        if got:
            return total
        return self._mark_to_market_unrealized()

    def _mark_to_market_unrealized(self) -> Decimal:
        """Fallback: executable unwind net x notional, summed over open hedges."""
        maker_cn = self.config.maker_connector
        taker_cn = self.config.taker_connector
        total = 0.0
        for info in self.completed_hedges.values():
            pair = info["pair"]
            if info["long_cn"] == maker_cn:
                maker_side_pos = "LONG"
                maker_entry = float(info["long_entry"]); taker_entry = float(info["short_entry"])
            else:
                maker_side_pos = "SHORT"
                maker_entry = float(info["short_entry"]); taker_entry = float(info["long_entry"])
            try:
                maker_bid = self.mdp.get_price_by_type(maker_cn, pair, PriceType.BestBid)
                maker_ask = self.mdp.get_price_by_type(maker_cn, pair, PriceType.BestAsk)
                if maker_side_pos == "LONG":
                    taker_px = self.mdp.get_price_by_type(taker_cn, pair, PriceType.BestAsk)
                    pnl_maker = (float(maker_bid) - maker_entry) / maker_entry
                    pnl_taker = (taker_entry - float(taker_px)) / taker_entry
                else:
                    taker_px = self.mdp.get_price_by_type(taker_cn, pair, PriceType.BestBid)
                    pnl_maker = (maker_entry - float(maker_ask)) / maker_entry
                    pnl_taker = (float(taker_px) - taker_entry) / taker_entry
            except Exception:
                continue
            notional = float(info["amount"]) * maker_entry
            total += (pnl_maker + pnl_taker) * notional
        return Decimal(str(total))

    # --------------------------------------------------- lead-lag close gate

    def record_mids(self, now: float) -> None:
        """Append current maker/taker mids for every open-hedge pair to the rolling
        history (trimmed to the lookback window). Cheap; call once per tick."""
        if not self.config.close_leadlag_gate_enabled:
            return
        lookback = float(self.config.close_leadlag_lookback_sec)
        maker_cn = self.config.maker_connector
        taker_cn = self.config.taker_connector
        pairs = {info["pair"] for info in self.completed_hedges.values()}
        for pair in pairs:
            try:
                m_mid = self.mdp.get_price_by_type(maker_cn, pair, PriceType.MidPrice)
                t_mid = self.mdp.get_price_by_type(taker_cn, pair, PriceType.MidPrice)
            except Exception:
                continue
            if m_mid is None or t_mid is None or m_mid <= 0 or t_mid <= 0:
                continue
            buf = self._mid_hist.setdefault(pair, deque())
            buf.append((now, float(m_mid), float(t_mid)))
            cutoff = now - lookback * 2.0          # keep a little extra
            while buf and buf[0][0] < cutoff:
                buf.popleft()
        # drop history for pairs with no open hedge
        for pair in list(self._mid_hist.keys()):
            if pair not in pairs:
                self._mid_hist.pop(pair, None)

    def _leadlag_gate_ok(self, pair: str, maker_side_pos: str, now: float) -> bool:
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
        buf = self._mid_hist.get(pair)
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

    def close_hedges_by_executable_pnl(
        self, executors, now: float,
        tick_shift: int = 1,
    ) -> None:
        min_hold = float(self.config.min_holding_time)
        max_hold = float(self.config.max_holding_time)
        min_profit = self.config.min_close_profit_pct

        # Finalize realized PnL for hedges whose close has completed (positions flat).
        self._try_settle(now)

        # Clean up pending eids where LIMIT close orders already filled, or trigger taker market close
        for eid in list(self.pending_close_eids):
            info = self.completed_hedges.get(eid)
            if not info:
                self.pending_close_eids.discard(eid)
                continue

            pair = info["pair"]
            maker_cn = self.config.maker_connector
            taker_cn = self.config.taker_connector

            if info["long_cn"] == maker_cn:
                maker_side_pos = "LONG"
                taker_side_pos = "SHORT"
                taker_close_trade_type = TradeType.BUY
            else:
                maker_side_pos = "SHORT"
                taker_side_pos = "LONG"
                taker_close_trade_type = TradeType.SELL

            maker_sz = self._get_pos_size(maker_cn, pair, maker_side_pos)
            taker_sz = self._get_pos_size(taker_cn, pair, taker_side_pos)

            if maker_sz < 1e-6 and taker_sz < 1e-6:
                self.logger.info(f"[CLOSE-DONE] {pair} both positions fully closed.")
                self._move_to_settling(eid, now)
                continue

            if maker_sz < 1e-6 and taker_sz >= 1e-6:
                # Maker leg has been filled! Close the taker leg via MARKET order.
                # Guard: only (re)send once; resend if still open after a short wait,
                # since a market close should fill near-instantly.
                last_sent = self.taker_close_sent.get(eid)
                if last_sent is not None and now - last_sent < 5.0:
                    continue
                self.logger.info(f"[TAKER-MAKER] Maker leg filled. Sending MARKET close for taker leg: {taker_side_pos} on {taker_cn} {pair} size={taker_sz:.4f}")
                # Cancel any pending maker orders first
                for oid, order_info in list(self.pending_close_orders.items()):
                    if order_info["eid"] == eid:
                        if order_info["cn"] == maker_cn:
                            try:
                                self.connectors[maker_cn].cancel(pair, oid)
                            except Exception:
                                pass
                        self.pending_close_orders.pop(oid, None)

                try:
                    taker_amt = Decimal(str(taker_sz))
                    # Reference price required so Binance's f"{price:f}" can't crash
                    # (see force-MARKET branch note). Fall back to MidPrice.
                    if taker_close_trade_type == TradeType.BUY:
                        ref_px = self.mdp.get_price_by_type(taker_cn, pair, PriceType.BestAsk)
                    else:
                        ref_px = self.mdp.get_price_by_type(taker_cn, pair, PriceType.BestBid)
                    if ref_px is None or ref_px <= 0:
                        ref_px = self.mdp.get_price_by_type(taker_cn, pair, PriceType.MidPrice)
                    if taker_close_trade_type == TradeType.BUY:
                        taker_oid = self.connectors[taker_cn].buy(
                            pair, taker_amt, price=ref_px,
                            order_type=OrderType.MARKET,
                            position_action=PositionAction.CLOSE,
                        )
                    else:
                        taker_oid = self.connectors[taker_cn].sell(
                            pair, taker_amt, price=ref_px,
                            order_type=OrderType.MARKET,
                            position_action=PositionAction.CLOSE,
                        )
                    self._register_close_order(taker_oid, eid, "taker", is_maker=False)
                    self.taker_close_sent[eid] = now
                    self.logger.info(f"[TAKER-MAKER-SENT] Taker MARKET close sent: {taker_oid}")
                    # Defer finalization: realized PnL is computed once positions go
                    # flat (taker fill captured) by _try_settle. Stop trading it now.
                    self._move_to_settling(eid, now)
                except Exception as ex:
                    self.logger.error(f"[TAKER-MAKER-ERROR] Failed to send taker market close: {ex}")
                continue

        # 1. Register new completed hedges
        for e in executors:
            eid = str(e.id)
            if eid in self.closed_executor_ids or eid in self.completed_hedges:
                continue
            if getattr(e, "close_type", None) != CloseType.COMPLETED or not e.is_done:
                continue

            ci = e.custom_info or {}
            maker_avg = Decimal(str(ci.get("maker_avg_fill_price", 0) or 0))
            taker_avg = Decimal(str(ci.get("taker_avg_fill_price", 0) or 0))
            if maker_avg <= 0:
                maker_avg = Decimal(str(ci.get("maker_target_price", 0) or 0))
            if taker_avg <= 0:
                taker_avg = Decimal(str(ci.get("taker_price", 0) or 0))
            if maker_avg <= 0 or taker_avg <= 0:
                self.logger.warning(f"[CLOSE-HFT] eid={eid[:8]} no fill prices in custom_info, skipping")
                continue

            pair = e.config.buying_market.trading_pair
            buy_cn = e.config.buying_market.connector_name
            sell_cn = e.config.selling_market.connector_name
            maker_side = e.config.maker_side
            amount = e.config.order_amount
            created = float(getattr(e.config, "timestamp", 0) or 0)

            long_cn = buy_cn
            short_cn = sell_cn
            if maker_side == TradeType.BUY:
                long_entry, short_entry = maker_avg, taker_avg
            else:
                long_entry, short_entry = taker_avg, maker_avg

            self.completed_hedges[eid] = {
                "pair": pair, "amount": amount, "created": created,
                "long_cn": long_cn, "long_entry": long_entry,
                "short_cn": short_cn, "short_entry": short_entry,
                "requeue_count": 0,
            }

        # 2. Evaluate and close
        # NOTE: iterate over a snapshot — the loop body calls _move_to_settling(),
        # which pops from self.completed_hedges. Iterating the live dict raised
        # "RuntimeError: dictionary changed size during iteration" and aborted the
        # whole close pass (observed live 2026-06-26), leaving legs un-closed.
        to_remove = []
        for eid, info in list(self.completed_hedges.items()):
            holding_sec = now - info["created"]
            if holding_sec < min_hold:
                continue
            if eid in self.pending_close_eids:
                continue

            pair = info["pair"]
            amount = info["amount"]
            long_cn, short_cn = info["long_cn"], info["short_cn"]
            long_entry, short_entry = info["long_entry"], info["short_entry"]
            maker_cn = self.config.maker_connector
            taker_cn = self.config.taker_connector

            # Find maker and taker sides
            if info["long_cn"] == maker_cn:
                maker_side_pos = "LONG"
                taker_side_pos = "SHORT"
                maker_entry = info["long_entry"]
                taker_entry = info["short_entry"]
                maker_close_trade_type = TradeType.SELL
                taker_close_trade_type = TradeType.BUY
            else:
                maker_side_pos = "SHORT"
                taker_side_pos = "LONG"
                maker_entry = info["short_entry"]
                taker_entry = info["long_entry"]
                maker_close_trade_type = TradeType.BUY
                taker_close_trade_type = TradeType.SELL

            try:
                # Get current prices
                maker_bid = self.mdp.get_price_by_type(maker_cn, pair, PriceType.BestBid)
                maker_ask = self.mdp.get_price_by_type(maker_cn, pair, PriceType.BestAsk)
                maker_mid = self.mdp.get_price_by_type(maker_cn, pair, PriceType.MidPrice)

                if taker_side_pos == "LONG":
                    taker_market_price = self.mdp.get_price_by_type(taker_cn, pair, PriceType.BestBid)
                else:
                    taker_market_price = self.mdp.get_price_by_type(taker_cn, pair, PriceType.BestAsk)

                if any(p is None or p <= 0 for p in (maker_bid, maker_ask, maker_mid, taker_market_price)):
                    continue
            except Exception:
                continue

            # Calculate current PnL on taker connector
            if taker_side_pos == "LONG":
                pnl_taker = (taker_market_price - taker_entry) / taker_entry
            else:
                pnl_taker = (taker_entry - taker_market_price) / taker_entry

            requeue_count = info.get("requeue_count", 0)
            max_requeue = self.config.max_close_requeue_attempts
            force_close = (holding_sec >= max_hold) or (requeue_count >= max_requeue)

            maker_sz = self._get_pos_size(maker_cn, pair, maker_side_pos)
            taker_sz = self._get_pos_size(taker_cn, pair, taker_side_pos)

            if maker_sz < 1e-6 and taker_sz < 1e-6:
                self.logger.info(
                    f"[CLOSE-HFT] {pair} positions already closed. Marking done."
                )
                self._move_to_settling(eid, now)
                continue

            close_cost = (
                self.config.maker_fee_pct
                + self.config.taker_fee_pct
                + self.config.slippage_buffer_pct
            )
            target_net_profit_pct = min_profit + close_cost

            # Calculate current expected Net PnL if we closed maker at market price
            if maker_side_pos == "LONG":
                pnl_maker_market = (maker_bid - maker_entry) / maker_entry
            else:
                pnl_maker_market = (maker_entry - maker_ask) / maker_entry
            executable_net = pnl_maker_market + pnl_taker

            # Only start close cycle if profitable OR forced. The LIMIT (non-forced)
            # post is additionally gated on the lead-lag signal so it fills when the
            # lagging maker venue is mid-catch-up (non-adverse); force_close is never
            # gated, so max_hold/escalation still bound the hold.
            if force_close or (holding_sec >= min_hold and executable_net >= min_profit
                               and self._leadlag_gate_ok(pair, maker_side_pos, now)):
                if force_close:
                    order_type = OrderType.MARKET
                    exit_price_maker = Decimal("0")
                    if holding_sec >= max_hold:
                        reason = f"TIMEOUT(requeue={requeue_count})"
                    else:
                        reason = f"ESCALATION(requeue={requeue_count})"
                else:
                    order_type = OrderType.LIMIT
                    required_maker_pnl = target_net_profit_pct - pnl_taker
                    if maker_side_pos == "LONG":
                        exit_price_maker = maker_entry * (Decimal("1") + required_maker_pnl)
                    else:
                        exit_price_maker = maker_entry * (Decimal("1") - required_maker_pnl)
                    reason = f"LIMIT_TARGET(requeue={requeue_count})"

                    # Apply tick shift adjustment to limit price
                    exit_price_maker = self.spread_engine.tick_adjusted_price(
                        maker_cn, pair, exit_price_maker,
                        TradeType.SELL if maker_side_pos == "LONG" else TradeType.BUY,
                        connectors=self.connectors, ticks=tick_shift,
                    )

                try:
                    self.logger.info(
                        f"[CLOSE-HFT-PRE] {pair} Maker@{maker_cn}({maker_side_pos}) amt={maker_sz:.4f} "
                        f"Taker@{taker_cn}({taker_side_pos}) amt={taker_sz:.4f}"
                    )

                    maker_oid = None
                    taker_oid = None

                    if order_type == OrderType.MARKET:
                        # Close both immediately.
                        # IMPORTANT: pass an explicit reference price even for MARKET
                        # orders. Binance perpetual's _place_order does an
                        # unconditional f"{price:f}" — a NaN/None default crashes the
                        # taker leg with TypeError, which left the taker (Binance) leg
                        # naked while the maker (Bitget) leg closed (one-legged close
                        # observed live 2026-06-26, e.g. ESPORTS net -1.40 USDT).
                        if maker_sz >= 1e-6:
                            maker_amt = Decimal(str(maker_sz))
                            maker_ref_px = maker_bid if maker_side_pos == "LONG" else maker_ask
                            maker_oid = self.connectors[maker_cn].sell(
                                pair, maker_amt, price=maker_ref_px,
                                order_type=OrderType.MARKET,
                                position_action=PositionAction.CLOSE,
                            ) if maker_side_pos == "LONG" else self.connectors[maker_cn].buy(
                                pair, maker_amt, price=maker_ref_px,
                                order_type=OrderType.MARKET,
                                position_action=PositionAction.CLOSE,
                            )
                            self._register_close_order(maker_oid, eid, "maker", is_maker=False)
                            self.logger.info(f"[CLOSE-HFT-SENT] MARKET CLOSE maker {pair} on {maker_cn} amt={maker_amt:.4f} -> oid={maker_oid}")

                        if taker_sz >= 1e-6:
                            taker_amt = Decimal(str(taker_sz))
                            taker_oid = self.connectors[taker_cn].sell(
                                pair, taker_amt, price=taker_market_price,
                                order_type=OrderType.MARKET,
                                position_action=PositionAction.CLOSE,
                            ) if taker_side_pos == "LONG" else self.connectors[taker_cn].buy(
                                pair, taker_amt, price=taker_market_price,
                                order_type=OrderType.MARKET,
                                position_action=PositionAction.CLOSE,
                            )
                            self._register_close_order(taker_oid, eid, "taker", is_maker=False)
                            self.logger.info(f"[CLOSE-HFT-SENT] MARKET CLOSE taker {pair} on {taker_cn} amt={taker_amt:.4f} -> oid={taker_oid}")

                        self._move_to_settling(eid, now)
                    else:
                        # LIMIT close on maker connector
                        if maker_sz >= 1e-6:
                            maker_amt = Decimal(str(maker_sz))
                            maker_oid = self.connectors[maker_cn].sell(
                                pair, maker_amt,
                                order_type=OrderType.LIMIT,
                                position_action=PositionAction.CLOSE,
                                price=exit_price_maker,
                            ) if maker_side_pos == "LONG" else self.connectors[maker_cn].buy(
                                pair, maker_amt,
                                order_type=OrderType.LIMIT,
                                position_action=PositionAction.CLOSE,
                                price=exit_price_maker,
                            )
                            self._register_close_order(maker_oid, eid, "maker", is_maker=True)
                            self.logger.info(f"[CLOSE-HFT-SENT] LIMIT CLOSE maker {pair} on {maker_cn} price={exit_price_maker:.5f} -> oid={maker_oid}")

                            self.pending_close_orders[maker_oid] = {
                                "cn": maker_cn, "pair": pair, "ts": now, "side": "SELL" if maker_side_pos == "LONG" else "BUY", "eid": eid
                            }
                            self.pending_close_eids.add(eid)
                        else:
                            # Maker already filled, close taker by market
                            if taker_sz >= 1e-6:
                                taker_amt = Decimal(str(taker_sz))
                                taker_oid = self.connectors[taker_cn].sell(
                                    pair, taker_amt, price=taker_market_price,
                                    order_type=OrderType.MARKET,
                                    position_action=PositionAction.CLOSE,
                                ) if taker_side_pos == "LONG" else self.connectors[taker_cn].buy(
                                    pair, taker_amt, price=taker_market_price,
                                    order_type=OrderType.MARKET,
                                    position_action=PositionAction.CLOSE,
                                )
                                self._register_close_order(taker_oid, eid, "taker", is_maker=False)
                                self.logger.info(f"[CLOSE-HFT-SENT] MARKET CLOSE taker {pair} on {taker_cn} amt={taker_amt:.4f} -> oid={taker_oid}")
                            self._move_to_settling(eid, now)

                    if maker_oid or taker_oid:
                        log_msg = (
                            f"[CLOSE-HFT] {pair} {reason} after {holding_sec:.0f}s | "
                            f"NetPnL={executable_net * 100:.3f}% | "
                            f"Type={order_type.name} | "
                            f"Maker@{maker_cn}({maker_side_pos}) {maker_entry:.5f}->{exit_price_maker:.5f} | "
                            f"Taker@{taker_cn}({taker_side_pos}) {taker_entry:.5f}->{taker_market_price:.5f}"
                        )
                        if "ESCALATION" in reason:
                            self.logger.warning(log_msg)
                        else:
                            self.logger.info(log_msg)

                except Exception as ex:
                    fail_count = self.close_fail_counts.get(eid, 0) + 1
                    self.close_fail_counts[eid] = fail_count
                    if fail_count >= 3:
                        self.logger.warning(
                            f"[CLOSE-HFT] {pair} close failed {fail_count}x, giving up. "
                            f"Close positions manually on {maker_cn} and {taker_cn}. Error: {ex}"
                        )
                        # Hand off to settling: realized is finalized once flat (manual
                        # close) or via the settling timeout fallback so it never leaks.
                        self._move_to_settling(eid, now)
                    else:
                        self.logger.warning(f"[CLOSE-HFT] {pair} close attempt {fail_count} failed: {ex}")

        for eid in to_remove:
            self.completed_hedges.pop(eid, None)

    # --------------------------------------------------- stale LIMIT close monitor

    def monitor_and_cancel_stale_close_orders(self, now: float) -> None:
        timeout = self.config.close_order_timeout_sec
        if timeout <= 0:
            return

        to_remove = []
        requeue_eids: Set[str] = set()
        done_eids: Set[str] = set()

        for oid, info in list(self.pending_close_orders.items()):
            age = now - info["ts"]
            if age >= timeout:
                cn = info["cn"]
                pair = info["pair"]
                eid = info["eid"]
                connector = self.connectors.get(cn)
                if connector:
                    try:
                        connector.cancel(pair, oid)
                        self.logger.info(
                            f"[CLOSE-CANCEL] Cancelled stale LIMIT close {oid[:12]} "
                            f"on {cn} {pair} (age={age:.0f}s, side={info['side']})"
                        )
                    except Exception as ex:
                        self.logger.debug(
                            f"[CLOSE-CANCEL] Order {oid[:12]} already filled/closed or cancel skipped: {ex}"
                        )

                # Check if both positions are already closed before deciding to requeue
                hedge_info = self.completed_hedges.get(eid)
                if hedge_info:
                    long_sz = self._get_pos_size(hedge_info["long_cn"], pair, "LONG")
                    short_sz = self._get_pos_size(hedge_info["short_cn"], pair, "SHORT")
                    if long_sz < 1e-6 and short_sz < 1e-6:
                        done_eids.add(eid)
                    else:
                        requeue_eids.add(eid)
                else:
                    requeue_eids.add(eid)
                to_remove.append(oid)

        for oid in to_remove:
            self.pending_close_orders.pop(oid, None)

        for eid in requeue_eids:
            self.pending_close_eids.discard(eid)
            info = self.completed_hedges.get(eid)
            if info:
                info["requeue_count"] = info.get("requeue_count", 0) + 1
                self.logger.info(
                    f"[CLOSE-REQUEUE] {eid[:8]} requeued for re-evaluation "
                    f"(requeue_count={info['requeue_count']})"
                )
            else:
                self.logger.info(f"[CLOSE-REQUEUE] {eid[:8]} requeued for re-evaluation")

        for eid in done_eids:
            self.logger.info(f"[CLOSE-DONE] {eid[:8]} both positions closed during stale cancel")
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
            pair = e.config.buying_market.trading_pair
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
        v = getattr(e, "filled_amount_quote", None) or Decimal("0")
        return v if v > 0 else Decimal("0")

    # alias for backward compat within this class
    def _filled_notional(self, e) -> Decimal:
        return self.filled_notional(e)
