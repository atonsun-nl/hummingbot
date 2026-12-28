"""
XEMM Perp Tiered Scanner v4 — Spread Engine.

Spread calculation, cost modelling, funding, ranking,
and top-pair selection with pair rotation.
"""

import time
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Dict, List, Optional, Set, Tuple

from hummingbot.core.data_type.common import PriceType, TradeType

from .config import XEMMPerpTieredScannerConfig
from .execution_math import is_lighter, quote_to_usdt, venue_pair


@dataclass
class RankingResult:
    """Result of scan_and_rank_pairs — returned to the main strategy."""
    spread_ranking: List[Tuple[str, Decimal, Decimal, Decimal, str]] = field(default_factory=list)


class SpreadEngine:
    """Calculates spreads, costs, and ranks pairs for trading."""

    def __init__(
        self,
        config: XEMMPerpTieredScannerConfig,
        market_data_provider,
        logger,
    ):
        self.config = config
        self.mdp = market_data_provider
        self.logger = logger

        buy_levels, sell_levels = config.parse_levels()
        self.parsed_buy_levels: List[Tuple[Decimal, Decimal]] = buy_levels
        self.parsed_sell_levels: List[Tuple[Decimal, Decimal]] = sell_levels
        self.buy_weight_sum: Decimal = sum((w for _, w in buy_levels), start=Decimal("0")) or Decimal("1")
        self.sell_weight_sum: Decimal = sum((w for _, w in sell_levels), start=Decimal("0")) or Decimal("1")

        self.ws_universe: List[str] = []
        self.rest_universe: List[str] = []
        self.spread_ranking: List[Tuple[str, Decimal, Decimal, Decimal, str]] = []
        self.rest_promoted_pairs: Set[str] = set()
        self.promote_logged_ts: Dict[str, float] = {}
        self.last_scan_log_ts: float = 0.0
        self.ws_replacements = {}
        self.symbol_map: Dict[Tuple[str, str], str] = {}

    # ---------------------------------------------------------------- cost model

    def spread_floor(self) -> Decimal:
        min_buy = min(t[0] for t in self.parsed_buy_levels)
        min_sell = min(t[0] for t in self.parsed_sell_levels)
        return min(min_buy, min_sell)

    def cost_pct(
        self, trading_pair: Optional[str] = None, maker_side: Optional[TradeType] = None,
        maker_connector: Optional[str] = None, taker_connector: Optional[str] = None,
    ) -> Decimal:
        if trading_pair is None:
            return Decimal("Infinity") if self.config.require_account_fees else (
                self.config.maker_fee_pct + 3 * self.config.taker_fee_pct
                + 3 * self.config.slippage_buffer_pct)
        maker = self.fee_rates(maker_connector or self.config.maker_connector, trading_pair)
        taker = self.fee_rates(taker_connector or self.config.taker_connector, trading_pair)
        if maker is None or taker is None:
            return Decimal("Infinity")
        # Entry maker+taker, then two taker exits at an assumed common price.
        return maker[0] + maker[1] + 2 * taker[1] + 3 * self.config.slippage_buffer_pct

    def fee_rates(self, connector_name: str, pair: str):
        connector = self.mdp.connectors.get(connector_name)
        accessor = getattr(connector, "account_fee_rates", None)
        cached = accessor(venue_pair(connector_name, pair)) if accessor is not None else None
        if cached is not None:
            maker, taker, age = cached
            if (age <= self.config.max_fee_age_sec and maker.is_finite() and taker.is_finite()
                    and abs(maker) < 1 and abs(taker) < 1):
                return maker, taker
        if not self.config.require_account_fees:
            return self.config.maker_fee_pct, self.config.taker_fee_pct
        return None

    def book_age(self, connector_name: str, pair: str) -> float:
        connector = self.mdp.connectors.get(connector_name)
        tracker = getattr(connector, "order_book_tracker", None)
        metrics = getattr(getattr(tracker, "metrics", None), "per_pair_metrics", {})
        applied = metrics.get(venue_pair(connector_name, pair))
        stamp = getattr(applied, "last_applied_timestamp", 0)
        message_stamp = getattr(applied, "last_applied_message_timestamp", 0)
        local_now, source_now = time.perf_counter(), time.time()
        if not (0 < stamp <= local_now and 0 < message_stamp <= source_now + self.config.max_book_age_sec):
            return float("inf")
        return max(0.0, local_now - stamp, source_now - message_stamp)

    def books_fresh(self, pair: str) -> bool:
        return all(self.book_age(cn, pair) <= self.config.max_book_age_sec
                   for cn in (self.config.maker_connector, self.config.taker_connector))

    def book_diagnostics(self, pair: str) -> str:
        """Explain freshness failures without fetching data or relaxing the entry gate."""
        local_now, source_now = time.perf_counter(), time.time()
        limit = self.config.max_book_age_sec
        details = [f"limit={limit:.3f}s now_epoch={source_now:.3f}"]
        for cn in (self.config.maker_connector, self.config.taker_connector):
            connector = self.mdp.connectors.get(cn)
            tracker = getattr(connector, "order_book_tracker", None)
            metrics = getattr(getattr(tracker, "metrics", None), "per_pair_metrics", {}).get(venue_pair(cn, pair))
            stamp = getattr(metrics, "last_applied_timestamp", 0)
            message_stamp = getattr(metrics, "last_applied_message_timestamp", 0)
            reasons = []
            if connector is None:
                reasons.append("NO_CONNECTOR")
            elif tracker is None:
                reasons.append("NO_TRACKER")
            elif metrics is None:
                reasons.append("NO_PAIR_METRICS")
            if not 0 < stamp <= local_now:
                reasons.append("INVALID_LOCAL_TIMESTAMP" if stamp else "NO_APPLIED_UPDATE")
            elif local_now - stamp > limit:
                reasons.append("LOCAL_AGE_EXCEEDED")
            if not 0 < message_stamp <= source_now + limit:
                reasons.append("INVALID_EXCHANGE_TIMESTAMP" if message_stamp else "NO_EXCHANGE_TIMESTAMP")
            elif source_now - message_stamp > limit:
                reasons.append("EXCHANGE_AGE_EXCEEDED")
            local_age = f"{local_now - stamp:.3f}s" if stamp > 0 else "unavailable"
            source_age = f"{source_now - message_stamp:.3f}s" if message_stamp > 0 else "unavailable"
            details.append(
                f"{cn}[reason={'+'.join(reasons) or 'FRESH'} applied_age={local_age} "
                f"exchange_age={source_age} applied_perf={stamp:.3f} exchange_epoch={message_stamp:.3f}]"
            )
        return " ".join(details)

    def min_eligible_raw_spread(self, trading_pair: Optional[str] = None) -> Decimal:
        if trading_pair is None:
            return self.spread_floor() + self.cost_pct()
        if trading_pair not in self.ws_universe:
            # Discovery estimates never authorize orders or request account fees for the REST universe.
            return (self.spread_floor() + self.config.maker_fee_pct + 3 * self.config.taker_fee_pct
                    + 3 * self.config.slippage_buffer_pct)
        # Either venue may be the resting maker.
        costs = [self.cost_pct(trading_pair)]
        if self.config.dynamic_resting_venue:
            costs.append(self.cost_pct(trading_pair, maker_connector=self.config.taker_connector,
                                       taker_connector=self.config.maker_connector))
        return max(self.spread_floor(), self.config.min_close_profit_pct,
                   self.config.min_close_profit_quote / self.config.cycle_notional_cap_quote) + min(costs)

    # ----------------------------------------------------------- spread calc

    def _price_usdt(self, cn: str, pair: str, price_type: PriceType) -> Optional[Decimal]:
        price = self.mdp.get_price_by_type(cn, venue_pair(cn, pair), price_type)
        return Decimal(str(price)) * quote_to_usdt(cn, pair) if price is not None else None

    def calculate_spread(
        self, trading_pair: str
    ) -> Optional[Tuple[Decimal, Decimal, Decimal, Decimal]]:
        try:
            maker_mid = self._price_usdt(
                self.config.maker_connector, trading_pair, PriceType.MidPrice
            )
            taker_mid = self._price_usdt(
                self.config.taker_connector, trading_pair, PriceType.MidPrice
            )
            if maker_mid is None or taker_mid is None:
                return None
            if maker_mid <= 0 or taker_mid <= 0:
                return None

            divergence = abs(maker_mid - taker_mid) / maker_mid
            if divergence > self.config.max_mark_divergence_pct:
                self.logger.debug(
                    f"{trading_pair}: skipped, mid divergence "
                    f"{divergence * 100:.3f}% > "
                    f"{self.config.max_mark_divergence_pct * 100:.3f}%"
                )
                return None

            maker_ask = self._price_usdt(
                self.config.maker_connector, trading_pair, PriceType.BestAsk
            )
            maker_bid = self._price_usdt(
                self.config.maker_connector, trading_pair, PriceType.BestBid
            )
            taker_ask = self._price_usdt(
                self.config.taker_connector, trading_pair, PriceType.BestAsk
            )
            taker_bid = self._price_usdt(
                self.config.taker_connector, trading_pair, PriceType.BestBid
            )
            if any(p is None or p <= 0 for p in (maker_ask, maker_bid, taker_ask, taker_bid)):
                return None

            buy_spread = (taker_bid - maker_ask) / maker_ask
            sell_spread = (maker_bid - taker_ask) / taker_ask
            if self.config.dynamic_resting_venue:
                layouts = self.calculate_entry_layouts(trading_pair)
                buy_candidates = layouts.get("BUY_PRIMARY", [])
                sell_candidates = layouts.get("SELL_PRIMARY", [])
                if buy_candidates:
                    buy_spread = max(item["spread"] for item in buy_candidates)
                if sell_candidates:
                    sell_spread = max(item["spread"] for item in sell_candidates)
            best_spread = max(buy_spread, sell_spread)
            return best_spread, buy_spread, sell_spread, maker_mid
        except Exception as e:
            self.logger.debug(f"Could not calculate spread for {trading_pair}: {e}")
            return None

    def calculate_entry_layouts(self, trading_pair: str) -> Dict[str, List[Dict]]:
        """Return both post-only maker layouts for each economic direction.

        BUY_PRIMARY means long config.maker_connector / short
        config.taker_connector. SELL_PRIMARY is the inverse. The spread uses
        same-side top-of-book prices because the maker order rests at its own
        touch and the hedge crosses the other venue only after a fill.
        """
        primary = self.config.maker_connector
        secondary = self.config.taker_connector
        try:
            a_bid = self._price_usdt(primary, trading_pair, PriceType.BestBid)
            a_ask = self._price_usdt(primary, trading_pair, PriceType.BestAsk)
            b_bid = self._price_usdt(secondary, trading_pair, PriceType.BestBid)
            b_ask = self._price_usdt(secondary, trading_pair, PriceType.BestAsk)
            if any(value is None or value <= 0 for value in (a_bid, a_ask, b_bid, b_ask)):
                return {}
            return {
                "BUY_PRIMARY": [
                    {
                        "spread": (b_bid - a_bid) / a_bid,
                        "maker_connector": primary,
                        "taker_connector": secondary,
                        "maker_side": TradeType.BUY,
                        "mid_price": (a_bid + a_ask) / Decimal("2"),
                    },
                    {
                        "spread": (b_ask - a_ask) / b_ask,
                        "maker_connector": secondary,
                        "taker_connector": primary,
                        "maker_side": TradeType.SELL,
                        "mid_price": (b_bid + b_ask) / Decimal("2"),
                    },
                ],
                "SELL_PRIMARY": [
                    {
                        "spread": (a_ask - b_ask) / a_ask,
                        "maker_connector": primary,
                        "taker_connector": secondary,
                        "maker_side": TradeType.SELL,
                        "mid_price": (a_bid + a_ask) / Decimal("2"),
                    },
                    {
                        "spread": (a_bid - b_bid) / b_bid,
                        "maker_connector": secondary,
                        "taker_connector": primary,
                        "maker_side": TradeType.BUY,
                        "mid_price": (b_bid + b_ask) / Decimal("2"),
                    },
                ],
            }
        except Exception as exc:
            self.logger.debug(f"Could not calculate entry layouts for {trading_pair}: {exc}")
            return {}

    def calculate_spread_from_rest_sync(
        self, trading_pair: str, rest_ticker_cache: Dict,
    ) -> Optional[Tuple[Decimal, Decimal, Decimal, Decimal]]:
        maker_cn = self.config.maker_connector
        taker_cn = self.config.taker_connector
        maker_sym = self.symbol_map.get(
            (maker_cn, trading_pair), trading_pair.replace("-", "")
        )
        taker_sym = self.symbol_map.get(
            (taker_cn, trading_pair), trading_pair.replace("-", "")
        )
        maker_data = rest_ticker_cache.get(maker_cn, {}).get(maker_sym)
        taker_data = rest_ticker_cache.get(taker_cn, {}).get(taker_sym)
        if maker_data is None or taker_data is None:
            return None
        try:
            maker_rate = quote_to_usdt(maker_cn, trading_pair)
            taker_rate = quote_to_usdt(taker_cn, trading_pair)
        except ValueError:
            return None
        maker_bid, maker_ask = (price * maker_rate for price in maker_data)
        taker_bid, taker_ask = (price * taker_rate for price in taker_data)
        maker_mid = (maker_bid + maker_ask) / Decimal("2")
        if maker_mid <= 0:
            return None
        if is_lighter(maker_cn) or is_lighter(taker_cn):
            taker_mid = (taker_bid + taker_ask) / Decimal("2")
            if abs(maker_mid - taker_mid) / maker_mid > self.config.max_mark_divergence_pct:
                return None
        if maker_ask <= 0 or taker_ask <= 0:
            return None
        buy_spread = (taker_bid - maker_ask) / maker_ask
        sell_spread = (maker_bid - taker_ask) / taker_ask
        best_spread = max(buy_spread, sell_spread)
        return best_spread, buy_spread, sell_spread, maker_mid

    def taker_depth_ok(
        self, trading_pair: str, maker_side: TradeType, amount_base: Decimal,
        taker_connector: Optional[str] = None,
    ) -> bool:
        if not self.config.taker_depth_check or amount_base <= 0:
            return True
        try:
            taker_connector = taker_connector or self.config.taker_connector
            native_pair = venue_pair(taker_connector, trading_pair)
            ob = self.mdp.get_order_book(taker_connector, native_pair)
            if ob is None:
                return False
            taker_is_buy = (maker_side == TradeType.SELL)
            ref_price_type = PriceType.BestAsk if taker_is_buy else PriceType.BestBid
            ref_price = self.mdp.get_price_by_type(
                taker_connector, native_pair, ref_price_type
            )
            if not ref_price or ref_price <= 0:
                return False
            res = ob.get_vwap_for_volume(taker_is_buy, float(amount_base))
            vwap = Decimal(str(res.result_price)) if res and res.result_price else Decimal("0")
            if not vwap.is_finite() or vwap <= 0 or Decimal(str(res.result_volume)) < amount_base:
                self.logger.info(
                    f"{trading_pair}: taker book has no VWAP for {amount_base} base "
                    "- insufficient depth, skipping level."
                )
                return False
            slippage = abs(vwap - ref_price) / ref_price
            if slippage > self.config.slippage_buffer_pct:
                self.logger.info(
                    f"{trading_pair} {maker_side.name}: taker VWAP slippage "
                    f"{slippage * 100:.3f}% > buffer "
                    f"{self.config.slippage_buffer_pct * 100:.3f}% "
                    f"(amount={amount_base}, ref={ref_price_type.name}={ref_price}); skipping level."
                )
                return False
            return True
        except Exception as ex:
            self.logger.debug(
                f"taker_depth_ok({trading_pair}) failed: {ex}; skipping order"
            )
            return False

    # ----------------------------------------------------------- ranking

    def scan_and_rank_pairs(
        self,
        rest_ticker_cache: Dict,
        quarantined_pairs: Set[str],
        now: float,
    ) -> None:
        results: List[Tuple[str, Decimal, Decimal, Decimal, str]] = []

        for pair in self.ws_universe:
            data = self.calculate_spread(pair)
            if data is None:
                continue
            best, buy, sell, _ = data
            results.append((pair, best, buy, sell, "WS"))

        for pair in self.rest_universe:
            if pair in self.ws_universe:
                continue
            data = self.calculate_spread_from_rest_sync(pair, rest_ticker_cache)
            if data is None:
                continue
            best, buy, sell, _ = data
            results.append((pair, best, buy, sell, "REST"))

        if not results and self.rest_universe and not rest_ticker_cache:
            self.logger.debug(
                "[REST SCAN] No REST ticker cache yet -- REST tier pairs "
                "will appear after first background scan completes."
            )

        results.sort(key=lambda x: self._ranking_score(x[0], x[1], x[4]), reverse=True)
        self.spread_ranking = results

        if now - self.last_scan_log_ts >= 60:
            self.last_scan_log_ts = now
            ws_ranked = [(p, s) for p, s, _, _, t in results if t == "WS"]
            rest_ranked = [(p, s) for p, s, _, _, t in results if t == "REST"]
            eligible = [(p, s) for p, s, _, _, _ in results if s >= self.min_eligible_raw_spread(p)]
            self.logger.info(
                f"Scan: WS={len(ws_ranked)} REST={len(rest_ranked)} "
                f"total={len(results)} pairs, {len(eligible)} eligible "
                f"(preliminary spread filter); WS_fresh={sum(self.books_fresh(p) for p, _ in ws_ranked)} "
                "Costs: per-symbol account rates, full-cycle fees and reserves. Top: "
                + ", ".join(f"{p} raw={s * 100:.3f}% min={self.min_eligible_raw_spread(p) * 100:.3f}% "
                            f"tier={tier}" for p, s, _, _, tier in results[:3])
            )

    # ----------------------------------------------------------- routing

    def _ranking_score(self, pair, raw, tier):
        if tier == "REST":
            return raw - self.min_eligible_raw_spread(pair)
        layouts = self.calculate_entry_layouts(pair)
        return max((layout["spread"] - self.cost_pct(pair, maker_connector=layout["maker_connector"],
                                                     taker_connector=layout["taker_connector"])
                    for choices in layouts.values() for layout in choices), default=Decimal("-Infinity"))

    def get_top_pairs(
        self,
        active_pairs: Set[str],
        switching_pairs: Set[str],
        pair_activated_ts: Dict[str, float],
        excluded_pairs: Set[str],
        now: float,
        occupied_pairs: Optional[Set[str]] = None,
    ) -> Tuple[List[str], List[str], List[str]]:
        """
        Returns:
            - to_add: pairs to activate
            - to_switch_out: pairs being rotated out (added to switching_pairs by caller)
            - rest_pairs_needing_ob: REST pairs that need OB subscription

        excluded_pairs: union of quarantined pairs and temporarily blacklisted pairs.
        """
        eligible = [
            (p, s, tier)
            for p, s, _, _, tier in self.spread_ranking
            if s >= self.min_eligible_raw_spread(p)
            and p not in excluded_pairs
        ]

        occupied_pairs = occupied_pairs or set()
        # Switching pairs retain their slots until their orders and positions settle.
        current_active = set(active_pairs)
        to_add, to_switch_out, rest_pairs_needing_ob = [], [], []
        rank_map = {p: self._ranking_score(p, s, tier) for p, s, _, _, tier in self.spread_ranking}
        for pair, spread, tier in eligible:
            spread = rank_map[pair]
            if pair in current_active or pair in switching_pairs:
                continue
            if len(current_active) >= self.config.max_active_pairs:
                switchable = [cp for cp in current_active
                              if cp not in occupied_pairs and cp not in switching_pairs
                              and cp not in to_add and cp not in to_switch_out
                              and now - pair_activated_ts.get(cp, 0) >= self.config.pair_rotation_cooldown_sec]
                if not switchable:
                    break
                worst = min(switchable, key=lambda cp: rank_map.get(cp, Decimal("-1")))
                if spread > rank_map.get(worst, Decimal("-1")) + self.config.min_spread_to_switch:
                    to_switch_out.append(worst)
                # Free the slot on a subsequent scan after cancellation, never repeatedly reuse it here.
                break
            if tier == "REST" and pair not in self.ws_universe:
                if not self.config.auto_promote:
                    continue
                if self.ws_replacements:
                    break
                if len(self.ws_universe) >= self.config.max_ws_pairs:
                    idle = [cp for cp in self.ws_universe if cp not in current_active
                            and cp not in occupied_pairs and cp not in switching_pairs]
                    if not idle:
                        continue
                    worst = min(idle, key=lambda cp: rank_map.get(cp, Decimal("-1")))
                    if spread <= rank_map.get(worst, Decimal("-1")) + self.config.min_spread_to_switch:
                        continue
                    self.ws_replacements[pair] = worst
                else:
                    self.ws_universe.append(pair)  # Reserve WS capacity until subscription finishes.
                rest_pairs_needing_ob.append(pair)
                break
            to_add.append(pair)
            current_active.add(pair)
        return to_add, to_switch_out, rest_pairs_needing_ob

    # ----------------------------------------------------------- sizing

    def total_notional_budget(self) -> Decimal:
        return (
            self.config.total_amount_quote
            * Decimal(self.config.leverage)
            * self.config.budget_utilization
        )

    def level_notional(self, maker_side: TradeType, weight: Decimal) -> Decimal:
        per_pair = self.total_notional_budget() / Decimal(self.config.max_active_pairs)
        per_side = per_pair / Decimal("2")
        weight_sum = (
            self.buy_weight_sum if maker_side == TradeType.BUY else self.sell_weight_sum
        )
        return min(per_side * (weight / weight_sum), self.config.cycle_notional_cap_quote)

    def per_pair_notional_budget(self) -> Decimal:
        return self.total_notional_budget() / Decimal(max(1, self.config.max_active_pairs))

    def imbalance_cap(self) -> Decimal:
        return self.per_pair_notional_budget() * self.config.max_notional_imbalance_pct

    # ----------------------------------------------------------- tick helpers

    def get_tick_size(self, connector_name: str, pair: str) -> Decimal:
        try:
            # caller should pass connectors if needed; fallback to mdp
            if hasattr(self.mdp, '_controllers'):
                pass
        except Exception:
            pass
        mid = self.mdp.get_price_by_type(connector_name, venue_pair(connector_name, pair), PriceType.MidPrice)
        return (mid or Decimal("1")) * Decimal("0.0001")

    def tick_adjusted_price(
        self, connector_name: str, pair: str, base_price: Decimal,
        side: TradeType, connectors: dict = None, ticks: int = 1
    ) -> Decimal:
        pair = venue_pair(connector_name, pair)
        tick = self.get_tick_size(connector_name, pair)
        # Try to get real tick size from connector trading rules
        if connectors:
            try:
                connector = connectors.get(connector_name)
                if connector and hasattr(connector, "get_trading_rules"):
                    rules = connector.get_trading_rules(pair)
                    if rules and hasattr(rules, "min_price_increment") and rules.min_price_increment > 0:
                        tick = Decimal(str(rules.min_price_increment))
            except Exception:
                pass

        shift = tick * ticks
        try:
            bid = self.mdp.get_price_by_type(connector_name, pair, PriceType.BestBid)
            ask = self.mdp.get_price_by_type(connector_name, pair, PriceType.BestAsk)
            if bid and ask and ask > bid:
                spread = ask - bid
                shift = min(shift, spread * Decimal("0.8"))
        except Exception:
            pass

        if side == TradeType.SELL:
            return max(base_price - shift, tick)
        return base_price + shift
