"""
XEMM Perp Tiered Scanner v3 — Position Auditor.

Position snapshots, periodic auditing, monkey-patching
connector buy/sell for CLOSE order logging.
"""

import logging
import time
import traceback
from typing import Dict, List

from hummingbot.core.data_type.common import OrderType, PositionAction


class PositionAuditor:
    """Tracks positions across ticks to detect unexpected closures."""

    def __init__(self, connectors: dict, logger):
        self.connectors = connectors
        self.logger = logger

        self.prev_positions: Dict[str, Dict[str, float]] = {}
        self.last_audit_ts: float = 0.0

    def snapshot_positions(self) -> Dict[str, Dict[str, float]]:
        """Take a snapshot of all positions on all connectors."""
        snapshot: Dict[str, Dict[str, float]] = {}
        for cn, connector in self.connectors.items():
            if not hasattr(connector, 'account_positions'):
                continue
            pos_map: Dict[str, float] = {}
            for key, pos in connector.account_positions.items():
                amt = float(pos.amount)
                if abs(amt) > 1e-8:
                    pos_map[key] = amt
            if pos_map:
                snapshot[cn] = pos_map
        return snapshot

    def format_pos_snapshot(self, snapshot: Dict[str, Dict[str, float]]) -> str:
        parts = []
        for cn, positions in snapshot.items():
            for key, amt in positions.items():
                parts.append(f"{cn}:{key}={amt:.4f}")
        return " | ".join(parts) if parts else "(no positions)"

    def log_position_audit(self, tag: str, prev: Dict[str, Dict[str, float]],
                           curr: Dict[str, Dict[str, float]]) -> None:
        all_connectors = set(prev.keys()) | set(curr.keys())
        changes: List[str] = []

        for cn in sorted(all_connectors):
            prev_pos = prev.get(cn, {})
            curr_pos = curr.get(cn, {})
            all_keys = set(prev_pos.keys()) | set(curr_pos.keys())
            for key in sorted(all_keys):
                p_amt = prev_pos.get(key, 0.0)
                c_amt = curr_pos.get(key, 0.0)
                if abs(p_amt) < 1e-8 and abs(c_amt) > 1e-8:
                    changes.append(f"NEW {cn}:{key} amt={c_amt:.4f}")
                elif abs(p_amt) > 1e-8 and abs(c_amt) < 1e-8:
                    changes.append(f"CLOSED {cn}:{key} was={p_amt:.4f}")
                elif abs(p_amt - c_amt) > 1e-6:
                    changes.append(f"CHANGED {cn}:{key} {p_amt:.4f}->{c_amt:.4f}")

        if changes:
            self.logger.warning(
                f"[POS-AUDIT-{tag}] {len(changes)} change(s): {' | '.join(changes)}"
            )

    def audit_positions(self, force: bool = False) -> None:
        """Periodic position audit. Runs every ~10s."""
        now = time.time()
        is_first = self.last_audit_ts == 0.0
        if not force and (now - self.last_audit_ts < 10.0):
            return
        self.last_audit_ts = now

        if is_first:
            self.patch_connectors_for_audit()

        try:
            curr = self.snapshot_positions()
            if is_first:
                self.logger.warning(
                    f"[POS-AUDIT-STARTUP] Initial positions: {self.format_pos_snapshot(curr)}"
                )
            else:
                self.log_position_audit("TICK", self.prev_positions, curr)
            self.prev_positions = curr
        except Exception as ex:
            self.logger.debug(f"[POS-AUDIT] Error during audit: {ex}")

    def patch_connectors_for_audit(self) -> None:
        """Monkey-patch sell/buy on connectors to log all CLOSE orders."""
        for cn, connector in self.connectors.items():
            if hasattr(connector, '_audit_patched'):
                continue
            original_sell = connector.sell
            original_buy = connector.buy

            def make_audited_sell(orig_sell, cn_name):
                def audited_sell(trading_pair, amount, order_type=OrderType.MARKET,
                                 price=None, position_action=PositionAction.NIL, **kwargs):
                    if position_action == PositionAction.CLOSE:
                        self.logger.warning(
                            f"[ORDER-AUDIT] SELL CLOSE on {cn_name} {trading_pair} "
                            f"amt={amount} type={order_type} price={price}"
                        )
                        tb = ''.join(traceback.format_stack()[-6:-1])
                        self.logger.debug(f"[ORDER-AUDIT] SELL CLOSE trace:\n{tb}")
                    return orig_sell(trading_pair, amount, order_type, price,
                                     position_action=position_action, **kwargs)
                return audited_sell

            def make_audited_buy(orig_buy, cn_name):
                def audited_buy(trading_pair, amount, order_type=OrderType.MARKET,
                                price=None, position_action=PositionAction.NIL, **kwargs):
                    if position_action == PositionAction.CLOSE:
                        self.logger.warning(
                            f"[ORDER-AUDIT] BUY CLOSE on {cn_name} {trading_pair} "
                            f"amt={amount} type={order_type} price={price}"
                        )
                        tb = ''.join(traceback.format_stack()[-6:-1])
                        self.logger.debug(f"[ORDER-AUDIT] BUY CLOSE trace:\n{tb}")
                    return orig_buy(trading_pair, amount, order_type, price,
                                    position_action=position_action, **kwargs)
                return audited_buy

            connector.sell = make_audited_sell(original_sell, cn)
            connector.buy = make_audited_buy(original_buy, cn)
            connector._audit_patched = True
            self.logger.info(f"[ORDER-AUDIT] Patched sell/buy on {cn} for CLOSE order logging")
