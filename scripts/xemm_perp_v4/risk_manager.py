"""
XEMM Perp Tiered Scanner v4 — Risk Manager.

Drawdown halt, consecutive failure spam detection,
perp-setup validation, and PnL tracking.
"""

from decimal import Decimal
from typing import Dict, List, Optional, Set

from hummingbot.core.data_type.common import PositionMode
from hummingbot.core.event.event_forwarder import EventForwarder
from hummingbot.core.event.events import AccountEvent

from .config import XEMMPerpTieredScannerConfig, is_perpetual_connector
from .execution_math import venue_pair


class RiskManager:
    """Monitors and enforces risk limits."""

    def __init__(
        self,
        config: XEMMPerpTieredScannerConfig,
        connectors: dict,
        logger,
    ):
        self.config = config
        self.connectors = connectors
        self.logger = logger

        self.trading_halted: bool = False
        self.halt_reason: Optional[str] = None
        self.halt_ts: float = 0.0

        self.perp_setup_validated: bool = False
        self.perp_setup_failed: bool = False
        self._leverage_deferred_logged: bool = False
        self.expected_position_modes: Dict[str, PositionMode] = {}
        self._confirmed_modes: Set[str] = set()
        self._mode_listeners = []

        self.failure_spam_threshold: int = 5

    # --------------------------------------------------- drawdown halt

    def realized_pnl_quote(self, executors) -> Decimal:
        total = Decimal("0")
        for e in executors:
            if not getattr(e, "is_done", False):
                continue
            info = getattr(e, "custom_info", None) or {}
            v = info.get("entry_net_pnl_quote", getattr(e, "net_pnl_quote", None)) or Decimal("0")
            try:
                total += Decimal(str(v))
            except Exception:
                continue
        return total

    def check_drawdown(self, pnl: Decimal, now: float) -> None:
        """Halt on real equity drawdown.

        `pnl` must be the HONEST total = realized (closed hedges, fees in) +
        unrealized (open hedges MTM), supplied by HedgeManager. The old
        executor.net_pnl_quote sum was the locked ENTRY spread (always ~positive)
        and never reflected close losses, so it could not protect anything.
        """
        drawdown_cooldown = 60
        if self.trading_halted and self.halt_reason == "drawdown":
            if now - self.halt_ts >= drawdown_cooldown:
                self.trading_halted = False
                self.halt_reason = None
                self.logger.info(
                    f"[DRAWDOWN] Cooldown elapsed ({drawdown_cooldown}s), resuming trading."
                )
            else:
                return
        if self.config.max_drawdown_pct <= 0:
            return
        budget = self.config.total_amount_quote
        if budget <= 0:
            return
        threshold = -(budget * self.config.max_drawdown_pct)
        if pnl <= threshold:
            self.trading_halted = True
            self.halt_reason = "drawdown"
            self.halt_ts = now
            self.logger.critical(
                f"[DRAWDOWN HALT] Realized PnL {pnl:+.2f} USDT <= "
                f"-{self.config.max_drawdown_pct * 100:.2f}% of "
                f"budget {budget:.2f} USDT. NEW orders halted for {drawdown_cooldown}s."
            )

    # --------------------------------------------------- failure spam detection

    def check_consecutive_order_failures(self, executors, now: float) -> None:
        from hummingbot.strategy_v2.models.executors import CloseType

        if self.trading_halted:
            return
        recent_failures = 0
        for e in executors:
            if not getattr(e, "is_done", False):
                continue
            ct = getattr(e, "close_type", None)
            if ct not in (CloseType.FAILED, CloseType.INSUFFICIENT_BALANCE):
                continue
            created = getattr(e.config, "timestamp", 0) or 0
            if now - created <= 60:
                recent_failures += 1

        if recent_failures >= self.failure_spam_threshold:
            self.trading_halted = True
            self.halt_reason = "order failures"
            self.logger.critical(
                f"[FAILURE HALT] {recent_failures} executors failed with "
                f"CloseType.FAILED within the last 60 seconds. "
                f"NEW orders halted. Check exchange margin mode / position mode "
                f"settings and restart the strategy."
            )

    # --------------------------------------------------- perp setup validation

    def validate_perp_setup(
        self, tick_counter: int, setup_pairs: Set[str], lazy_setup: bool,
    ) -> None:
        if self.perp_setup_validated or self.perp_setup_failed:
            return
        if not self.position_modes_ready():
            return
        if self.config.perp_setup_validation_after_ticks <= 0:
            self.perp_setup_validated = True
            return
        if tick_counter < self.config.perp_setup_validation_after_ticks:
            return

        problems: List[str] = []
        leverage_skipped = False
        for cn in (self.config.maker_connector, self.config.taker_connector):
            connector = self.connectors.get(cn)
            if connector is None:
                continue
            expected_mode = self.expected_position_modes.get(cn, self.config.position_mode)
            try:
                if hasattr(connector, "position_mode"):
                    actual_mode = connector.position_mode
                    if actual_mode != expected_mode:
                        problems.append(
                            f"{cn}: position_mode={actual_mode} expected={expected_mode}"
                        )
                else:
                    problems.append(f"{cn}: missing position_mode attribute")
            except Exception as ex:
                problems.append(f"{cn}: cannot read position_mode ({ex})")

            if hasattr(connector, "margin_mode"):
                try:
                    actual_margin = connector.margin_mode
                    if actual_margin is not None and str(actual_margin.value) != self.config.margin_mode.upper():
                        problems.append(
                            f"{cn}: margin_mode={actual_margin.value}, "
                            f"expected={self.config.margin_mode.upper()}"
                        )
                except Exception:
                    pass

            sample_pairs = list(setup_pairs)[:5] if setup_pairs else []
            if not sample_pairs and lazy_setup:
                leverage_skipped = True
                continue
            for pair in sample_pairs:
                try:
                    native_pair = venue_pair(cn, pair)
                    if (callable(getattr(type(connector), "entry_account_clear", None))
                            and not connector.is_leverage_confirmed(native_pair, self.config.leverage)):
                        leverage_skipped = True
                        continue
                    actual_lev = int(connector.get_leverage(native_pair))
                    if actual_lev != self.config.leverage:
                        problems.append(
                            f"{cn} {pair}: leverage={actual_lev}x "
                            f"expected={self.config.leverage}x"
                        )
                        break
                except Exception:
                    continue

        if problems:
            self.perp_setup_failed = True
            self.trading_halted = True
            self.halt_reason = "perp setup mismatch"
            for p in problems:
                self.logger.critical(f"[PERP SETUP] {p}")
            self.logger.critical(
                "[PERP SETUP] Halting NEW orders. Fix exchange-side configuration "
                "(margin mode / position mode / leverage) and restart the strategy."
            )
        elif leverage_skipped:
            if not self._leverage_deferred_logged:
                self.logger.info(
                    "[PERP SETUP] Leverage validation deferred until exchange confirmation."
                )
                self._leverage_deferred_logged = True
        else:
            self.perp_setup_validated = True
            self.logger.info(
                f"[PERP SETUP] Verified position_mode={self.config.position_mode.name} "
                f"and leverage={self.config.leverage}x on sampled pairs."
            )

    # --------------------------------------------------- position mode / leverage setup

    def apply_position_mode(self) -> None:
        self._confirmed_modes.clear()
        self._leverage_deferred_logged = False
        for connector_name in (self.config.maker_connector, self.config.taker_connector):
            connector = self.connectors.get(connector_name)
            if connector is None:
                continue
            if not is_perpetual_connector(connector_name):
                continue
            expected_mode = self.config.position_mode
            self.expected_position_modes[connector_name] = expected_mode

            def succeeded(event, cn=connector_name):
                if event.position_mode == self.config.position_mode:
                    self._confirmed_modes.add(cn)

            def failed(event, cn=connector_name):
                self._confirmed_modes.discard(cn)
                self.perp_setup_failed = True
                self.trading_halted = True
                self.halt_reason = "position mode change failed"
                self.logger.error(f"[PERP SETUP] {cn}: {event.message}")

            for tag, listener in ((AccountEvent.PositionModeChangeSucceeded, succeeded),
                                  (AccountEvent.PositionModeChangeFailed, failed)):
                forwarder = EventForwarder(listener)
                connector.add_listener(tag, forwarder)
                self._mode_listeners.append((connector, tag, forwarder))
            try:
                if expected_mode not in connector.supported_position_modes():
                    raise ValueError(f"Unsupported position mode {expected_mode}")
                connector.set_position_mode(expected_mode)
            except Exception as exc:
                self.perp_setup_failed = True
                self.trading_halted = True
                self.halt_reason = "position mode change failed"
                self.logger.error(f"[PERP SETUP] {connector_name}: {exc}")

    def position_modes_ready(self) -> bool:
        names = (self.config.maker_connector, self.config.taker_connector)
        return not self.perp_setup_failed and all(
            cn in self._confirmed_modes and self.connectors[cn].ready
            and self.connectors[cn].position_mode == self.config.position_mode for cn in names
        )

    def stop(self):
        for connector, tag, listener in self._mode_listeners:
            connector.remove_listener(tag, listener)
        self._mode_listeners.clear()

    def apply_full_setup(self, all_pairs: Set[str]) -> Set[str]:
        setup_pairs: Set[str] = set()
        self.apply_position_mode()
        for connector_name in (self.config.maker_connector, self.config.taker_connector):
            connector = self.connectors.get(connector_name)
            if connector is None:
                continue
            if not is_perpetual_connector(connector_name):
                continue
            for pair in all_pairs:
                try:
                    connector.set_leverage(venue_pair(connector_name, pair), self.config.leverage)
                    setup_pairs.add(pair)
                except Exception as e:
                    self.logger.warning(
                        f"Could not set leverage {self.config.leverage}x on "
                        f"{connector_name} {pair}: {e}"
                    )
        return setup_pairs

    def lazy_setup_pair(self, trading_pair: str, setup_pairs: Set[str]) -> bool:
        if trading_pair in setup_pairs:
            return True
        success = True
        for connector_name in (self.config.maker_connector, self.config.taker_connector):
            connector = self.connectors.get(connector_name)
            if connector is None:
                continue
            if not is_perpetual_connector(connector_name):
                continue
            try:
                connector.set_leverage(venue_pair(connector_name, trading_pair), self.config.leverage)
                self.logger.info(
                    f"[LAZY SETUP] {connector_name} {trading_pair}: "
                    f"requested leverage {self.config.leverage}x"
                )
            except Exception as e:
                err_msg = str(e).lower()
                if "active positions exist" in err_msg:
                    self.logger.warning(
                        f"[LAZY SETUP] {connector_name} {trading_pair}: "
                        f"leverage change skipped (active positions): {e}"
                    )
                    success = False
                else:
                    self.logger.error(
                        f"[LAZY SETUP] FAILED {connector_name} {trading_pair}: {e}"
                    )
                    success = False
        if success:
            setup_pairs.add(trading_pair)
        return success
