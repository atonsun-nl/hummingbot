"""
XEMM Perp Tiered Scanner v3 — Spread Engine.

Spread calculation, cost modelling, funding, ranking,
and top-pair selection with pair rotation.
"""

import logging
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Dict, List, Optional, Set, Tuple

from hummingbot.core.data_type.common import PriceType, TradeType

from .config import XEMMPerpTieredScannerConfig, parse_level_string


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
        self.symbol_map: Dict[Tuple[str, str], str] = {}

    # ---------------------------------------------------------------- cost model

    def spread_floor(self) -> Decimal:
        min_buy = min(t[0] for t in self.parsed_buy_levels)
        min_sell = min(t[0] for t in self.parsed_sell_levels)
        return min(min_buy, min_sell)

    def cost_pct(
        self, trading_pair: Optional[str] = None, maker_side: Optional[TradeType] = None
    ) -> Decimal:
        return (
            self.config.maker_fee_pct
            + self.config.taker_fee_pct
            + self.config.slippage_buffer_pct
        )

    def min_eligible_raw_spread(self, trading_pair: Optional[str] = None) -> Decimal:
        return self.spread_floor() + self.cost_pct(trading_pair)

    # ----------------------------------------------------------- spread calc

    def calculate_spread(
        self, trading_pair: str
    ) -> Optional[Tuple[Decimal, Decimal, Decimal, Decimal]]:
        try:
            maker_mid = self.mdp.get_price_by_type(
                self.config.maker_connector, trading_pair, PriceType.MidPrice
            )
            taker_mid = self.mdp.get_price_by_type(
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

            maker_ask = self.mdp.get_price_by_type(
                self.config.maker_connector, trading_pair, PriceType.BestAsk
            )
            maker_bid = self.mdp.get_price_by_type(
                self.config.maker_connector, trading_pair, PriceType.BestBid
            )
            taker_ask = self.mdp.get_price_by_type(
                self.config.taker_connector, trading_pair, PriceType.BestAsk
            )
            taker_bid = self.mdp.get_price_by_type(
                self.config.taker_connector, trading_pair, PriceType.BestBid
            )
            if any(p is None or p <= 0 for p in (maker_ask, maker_bid, taker_ask, taker_bid)):
                return None

            buy_spread = (taker_bid - maker_ask) / maker_ask
            sell_spread = (maker_bid - taker_ask) / taker_ask
            best_spread = max(buy_spread, sell_spread)
            return best_spread, buy_spread, sell_spread, maker_mid
        except Exception as e:
            self.logger.debug(f"Could not calculate spread for {trading_pair}: {e}")
            return None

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
        maker_bid, maker_ask = maker_data
        taker_bid, taker_ask = taker_data
        maker_mid = (maker_bid + maker_ask) / Decimal("2")
        if maker_mid <= 0:
            return None
        if maker_ask <= 0 or taker_ask <= 0:
            return None
        buy_spread = (taker_bid - maker_ask) / maker_ask
        sell_spread = (maker_bid - taker_ask) / taker_ask
        best_spread = max(buy_spread, sell_spread)
        return best_spread, buy_spread, sell_spread, maker_mid

    def taker_depth_ok(
        self, trading_pair: str, maker_side: TradeType, amount_base: Decimal
    ) -> bool:
        if not self.config.taker_depth_check or amount_base <= 0:
            return True
        try:
            ob = self.mdp.get_order_book(self.config.taker_connector, trading_pair)
            if ob is None:
                return True
            taker_is_buy = (maker_side == TradeType.SELL)
            ref_price_type = PriceType.BestAsk if taker_is_buy else PriceType.BestBid
            ref_price = self.mdp.get_price_by_type(
                self.config.taker_connector, trading_pair, ref_price_type
            )
            if not ref_price or ref_price <= 0:
                return True
            res = ob.get_vwap_for_volume(taker_is_buy, float(amount_base))
            vwap = Decimal(str(res.result_price)) if res and res.result_price else Decimal("0")
            if vwap <= 0:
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
                f"taker_depth_ok({trading_pair}) failed: {ex}; allowing order"
            )
            return True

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

        results.sort(key=lambda x: x[1], reverse=True)
        self.spread_ranking = results

        if now - self.last_scan_log_ts >= 60:
            self.last_scan_log_ts = now
            min_eligible = self.min_eligible_raw_spread()
            ws_ranked = [(p, s) for p, s, _, _, t in results if t == "WS"]
            rest_ranked = [(p, s) for p, s, _, _, t in results if t == "REST"]
            eligible = [(p, s) for p, s, _, _, _ in results if s >= min_eligible]
            self.logger.info(
                f"Scan: WS={len(ws_ranked)} REST={len(rest_ranked)} "
                f"total={len(results)} pairs, {len(eligible)} eligible "
                f"(>= {min_eligible*100:.3f}%). "
                f"Cost: floor={self.spread_floor()*100:.3f}% "
                f"+ mkr={self.config.maker_fee_pct*100:.3f}% "
                f"+ tkr={self.config.taker_fee_pct*100:.3f}% "
                f"+ slip={self.config.slippage_buffer_pct*100:.3f}% "
                f"= {min_eligible*100:.3f}%. Top: "
                + ", ".join(f"{p}={s*100:.3f}%" for p, s, _, _, _ in results[:3])
            )

    # ----------------------------------------------------------- routing

    def get_top_pairs(
        self,
        active_pairs: Set[str],
        switching_pairs: Set[str],
        pair_activated_ts: Dict[str, float],
        excluded_pairs: Set[str],
        now: float,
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

        current_active = active_pairs - switching_pairs
        to_add: List[str] = []
        to_switch_out: List[str] = []
        rest_pairs_needing_ob: List[str] = []

        rank_map = {p: s for p, s, _, _, _ in self.spread_ranking}
        for pair, spread, tier in eligible:
            if pair in current_active or pair in to_add:
                continue

            if tier == "REST":
                if not self.config.auto_promote:
                    last_log = self.promote_logged_ts.get(pair, 0)
                    if now - last_log >= 60:
                        self.promote_logged_ts[pair] = now
                        self.logger.info(
                            f"[PROMOTE] {pair}: REST tier pair with spread "
                            f"{spread * 100:.3f}% ranks in top but auto_promote=False. "
                            f"Enable auto_promote to trade."
                        )
                    continue
                if pair not in self.ws_universe:
                    self.rest_promoted_pairs.add(pair)
                    self.ws_universe.append(pair)
                    self.ws_universe.sort()
                    if pair in self.rest_universe:
                        try:
                            self.rest_universe.remove(pair)
                        except ValueError:
                            pass
                    rest_pairs_needing_ob.append(pair)
                    self.logger.info(
                        f"[PROMOTE] {pair}: scheduling orderbook subscription"
                    )

            if len(current_active) + len(to_add) < self.config.max_active_pairs:
                to_add.append(pair)
            elif current_active:
                switchable = [
                    (cp, rank_map.get(cp, Decimal("-1")))
                    for cp in current_active
                    if now - pair_activated_ts.get(cp, 0) >= self.config.min_holding_time
                    and cp not in switching_pairs
                ]
                if not switchable:
                    break
                worst_pair, worst_spread = min(switchable, key=lambda x: x[1])
                if spread > worst_spread + self.config.min_spread_to_switch:
                    to_add.append(pair)
                    to_switch_out.append(worst_pair)
                else:
                    break
            else:
                break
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
        return per_side * (weight / weight_sum)

    def per_pair_notional_budget(self) -> Decimal:
        return self.total_notional_budget() / Decimal(max(1, self.config.max_active_pairs))

    def imbalance_cap(self) -> Decimal:
        return self.per_pair_notional_budget() * self.config.max_notional_imbalance_pct

    # ----------------------------------------------------------- tick helpers

    def get_tick_size(self, connector_name: str, pair: str) -> Decimal:
        try:
            connector = None
            # caller should pass connectors if needed; fallback to mdp
            if hasattr(self.mdp, '_controllers'):
                pass
        except Exception:
            pass
        mid = self.mdp.get_price_by_type(connector_name, pair, PriceType.MidPrice)
        return (mid or Decimal("1")) * Decimal("0.0001")

    def tick_adjusted_price(
        self, connector_name: str, pair: str, base_price: Decimal,
        side: TradeType, connectors: dict = None, ticks: int = 1
    ) -> Decimal:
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
