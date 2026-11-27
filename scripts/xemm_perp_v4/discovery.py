"""
XEMM Perp Tiered Scanner v4 — Auto-Discovery of USDT Perpetual Pairs.

Async fetch via aiohttp, sync wrapper for init_markets.
"""

import asyncio
import logging
import threading
from decimal import Decimal
from typing import Dict, List, Optional, Set, Tuple

try:
    import aiohttp
    AIOHTTP_AVAILABLE = True
except ImportError:
    AIOHTTP_AVAILABLE = False

_log = logging.getLogger("hummingbot.strategy.xemm_perp_v4.discovery")

# Same base ticker can denote different assets on two venues; anything above this
# mid-price divergence during prescan is a symbol collision, not tradable edge.
MAX_PRESCAN_DIVERGENCE = 0.10


async def _aiohttp_get_json(session: aiohttp.ClientSession, url: str) -> Optional[dict]:
    try:
        async with session.get(url) as resp:
            if resp.status != 200:
                _log.warning(f"[DISCOVERY] HTTP {resp.status} from {url}")
                return None
            return await resp.json(content_type=None)
    except Exception as e:
        _log.warning(f"[DISCOVERY] aiohttp error {url}: {e}")
        return None


async def _async_fetch_binance_perp_pairs(session: aiohttp.ClientSession) -> Set[str]:
    data = await _aiohttp_get_json(session, "https://fapi.binance.com/fapi/v1/exchangeInfo")
    if not data:
        return set()
    pairs: Set[str] = set()
    for sym in data.get("symbols", []):
        if (
            sym.get("quoteAsset") == "USDT"
            and sym.get("status") == "TRADING"
            and sym.get("contractType") == "PERPETUAL"
        ):
            base = sym.get("baseAsset", "")
            if base and base.isascii():
                pairs.add(f"{base}-USDT")
    return pairs


async def _async_fetch_kucoin_perp_pairs(session: aiohttp.ClientSession) -> Set[str]:
    data = await _aiohttp_get_json(session, "https://api-futures.kucoin.com/api/v1/contracts/active")
    if not isinstance(data, dict) or data.get("code") != "200000":
        return set()
    pairs: Set[str] = set()
    for item in data.get("data", []):
        if item.get("quoteCurrency") == "USDT" and item.get("status") == "Open":
            base = item.get("baseCurrency", "")
            if base and base.isascii():
                # Keep the venue's own naming: the connector maps XBTUSDTM to
                # XBT-USDT, so renaming XBT->BTC here would yield a pair it
                # cannot resolve. Costs the BTC pair on cross-venue intersects.
                pairs.add(f"{base}-USDT")
    return pairs


async def _async_fetch_bitget_perp_pairs(session: aiohttp.ClientSession) -> Set[str]:
    data = await _aiohttp_get_json(
        session, "https://api.bitget.com/api/v2/mix/market/contracts?productType=USDT-FUTURES"
    )
    if not isinstance(data, dict) or data.get("code") != "00000":
        return set()
    pairs: Set[str] = set()
    for item in data.get("data", []):
        if item.get("quoteCoin") == "USDT":
            base = item.get("baseCoin", "")
            if base and base.isascii():
                pairs.add(f"{base}-USDT")
    return pairs


async def _async_fetch_bybit_perp_pairs(session: aiohttp.ClientSession) -> Set[str]:
    pairs: Set[str] = set()
    cursor = ""
    for _ in range(5):  # cursor pagination, bounded
        url = "https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000"
        if cursor:
            url += f"&cursor={cursor}"
        data = await _aiohttp_get_json(session, url)
        if not isinstance(data, dict) or data.get("retCode") != 0:
            break
        result = data.get("result") or {}
        for item in result.get("list", []):
            if (
                item.get("quoteCoin") == "USDT"
                and item.get("status") == "Trading"
                and item.get("contractType") == "LinearPerpetual"
            ):
                base = item.get("baseCoin", "")
                if base and base.isascii():
                    pairs.add(f"{base}-USDT")
        cursor = result.get("nextPageCursor") or ""
        if not cursor:
            break
    return pairs


async def _async_fetch_gate_perp_pairs(session: aiohttp.ClientSession) -> Set[str]:
    data = await _aiohttp_get_json(session, "https://api.gateio.ws/api/v4/futures/usdt/contracts")
    if not isinstance(data, list):
        return set()
    pairs = set()
    for item in data:
        if not isinstance(item, dict):
            continue
        symbol = item.get("name", "")
        if (not isinstance(symbol, str) or symbol.count("_") != 1 or not symbol.endswith("_USDT")
                or item.get("in_delisting", False) or item.get("status", "trading") != "trading"
                or item.get("type", "direct") != "direct"):
            continue
        base = symbol[:-5]
        if base and base.isascii():
            pairs.add(f"{base}-USDT")
    return pairs


def parse_gate_perp_tickers(data) -> Dict[str, Tuple[Decimal, Decimal, Decimal]]:
    """Gate exchange symbols -> bid, ask and 24h quote volume in USDT."""
    result = {}
    if not isinstance(data, list):
        return result
    for item in data:
        if not isinstance(item, dict):
            continue
        symbol = item.get("contract", "")
        if (not isinstance(symbol, str) or symbol.count("_") != 1
                or not symbol.endswith("_USDT") or not symbol[:-5] or not symbol.isascii()):
            continue
        try:
            bid = Decimal(str(item.get("highest_bid", 0) or 0))
            ask = Decimal(str(item.get("lowest_ask", 0) or 0))
            volume = Decimal(str(item.get("volume_24h_quote", item.get("volume_24h_usd", 0)) or 0))
            if (bid.is_finite() and ask.is_finite() and volume.is_finite()
                    and 0 < bid <= ask and volume >= 0):
                result[symbol] = (bid, ask, volume)
        except (ValueError, TypeError, ArithmeticError):
            continue
    return result


async def _async_fetch_gate_tickers(session: aiohttp.ClientSession) -> Dict[str, Tuple[float, float, float]]:
    data = await _aiohttp_get_json(session, "https://api.gateio.ws/api/v4/futures/usdt/tickers")
    return {symbol.replace("_", "-"): tuple(float(value) for value in row)
            for symbol, row in parse_gate_perp_tickers(data).items()}


async def _async_fetch_exchange_pairs(connector_name: str, session: aiohttp.ClientSession) -> Set[str]:
    cn = connector_name.lower()
    if "binance" in cn and "perpetual" in cn:
        return await _async_fetch_binance_perp_pairs(session)
    if "kucoin" in cn and "perpetual" in cn:
        return await _async_fetch_kucoin_perp_pairs(session)
    if "bitget" in cn and "perpetual" in cn:
        return await _async_fetch_bitget_perp_pairs(session)
    if "bybit" in cn and "perpetual" in cn:
        return await _async_fetch_bybit_perp_pairs(session)
    if cn == "gate_io_perpetual":
        return await _async_fetch_gate_perp_pairs(session)
    _log.warning(f"[DISCOVERY] No parser for {connector_name}")
    return set()


# --- Prescan spread helpers (used during discovery phase) ---

async def _async_fetch_binance_tickers(session: aiohttp.ClientSession) -> Dict[str, Tuple[float, float, float]]:
    result = {}
    # /fapi/v1/ticker/24hr carries no bid/ask on USDⓈ-M futures — bid/ask come
    # from bookTicker, quote volume from 24hr; merged by symbol.
    book, stats = await asyncio.gather(
        _aiohttp_get_json(session, "https://fapi.binance.com/fapi/v1/ticker/bookTicker"),
        _aiohttp_get_json(session, "https://fapi.binance.com/fapi/v1/ticker/24hr"),
    )
    if not isinstance(book, list):
        return result

    volumes: Dict[str, float] = {}
    if isinstance(stats, list):
        for t in stats:
            volumes[t.get("symbol", "")] = float(t.get("quoteVolume", 0) or 0)

    for t in book:
        sym = t.get("symbol", "")
        if not sym.endswith("USDT"):
            continue
        base = sym[:-4]
        pair = f"{base}-USDT"
        bid = float(t.get("bidPrice", 0) or 0)
        ask = float(t.get("askPrice", 0) or 0)
        # quoteVolume is in USDT
        vol = volumes.get(sym, 0.0)
        if bid > 0 and ask > 0:
            result[pair] = (bid, ask, vol)
    return result


async def _async_fetch_kucoin_allTickers(session: aiohttp.ClientSession) -> Dict[str, Tuple[float, float, float]]:
    """KuCoin futures symbols are BASE+QUOTE+"M" (XBTUSDTM) and allTickers carries
    no volume — so the symbol->pair map and 24h turnover both come from
    contracts/active, joined with allTickers for bid/ask."""
    result = {}
    contracts, tickers = await asyncio.gather(
        _aiohttp_get_json(session, "https://api-futures.kucoin.com/api/v1/contracts/active"),
        _aiohttp_get_json(session, "https://api-futures.kucoin.com/api/v1/allTickers"),
    )
    if not isinstance(contracts, dict) or contracts.get("code") != "200000":
        return result
    if not isinstance(tickers, dict) or tickers.get("code") != "200000":
        return result

    # symbol -> (pair, 24h quote volume)
    meta: Dict[str, Tuple[str, float]] = {}
    for item in contracts.get("data", []):
        if item.get("quoteCurrency") != "USDT" or item.get("status") != "Open":
            continue
        base = item.get("baseCurrency", "")
        sym = item.get("symbol", "")
        if not base or not sym or not base.isascii():
            continue
        # turnoverOf24h is quote volume in USDT
        meta[sym] = (f"{base}-USDT", float(item.get("turnoverOf24h", 0) or 0))

    for item in tickers.get("data", []):
        entry = meta.get(item.get("symbol", ""))
        if entry is None:
            continue
        pair, vol = entry
        bid = float(item.get("bestBidPrice", 0) or 0)
        ask = float(item.get("bestAskPrice", 0) or 0)
        if bid > 0 and ask > 0:
            result[pair] = (bid, ask, vol)
    return result


async def _async_fetch_bitget_tickers(session: aiohttp.ClientSession) -> Dict[str, Tuple[float, float, float]]:
    result = {}
    data = await _aiohttp_get_json(
        session, "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES"
    )
    if isinstance(data, dict) and data.get("code") == "00000":
        for item in data.get("data", []):
            # v2 tickers carries no baseCoin — derive it from the symbol
            sym = item.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            base = sym[:-4]
            pair = f"{base}-USDT"
            bid = float(item.get("bidPr", 0) or 0)
            ask = float(item.get("askPr", 0) or 0)
            # quoteVolume is volume in USDT
            vol = float(item.get("quoteVolume", 0) or 0)
            if bid > 0 and ask > 0:
                result[pair] = (bid, ask, vol)
    return result


async def _async_fetch_bybit_tickers(session: aiohttp.ClientSession) -> Dict[str, Tuple[float, float, float]]:
    result = {}
    data = await _aiohttp_get_json(session, "https://api.bybit.com/v5/market/tickers?category=linear")
    if isinstance(data, dict) and data.get("retCode") == 0:
        for item in (data.get("result") or {}).get("list", []):
            sym = item.get("symbol", "")
            # skip dated futures (BTCUSDT-25DEC26) and USDC perps (BTCPERP)
            if not sym.endswith("USDT") or "-" in sym:
                continue
            base = sym[:-4]
            pair = f"{base}-USDT"
            bid = float(item.get("bid1Price", 0) or 0)
            ask = float(item.get("ask1Price", 0) or 0)
            # turnover24h is quote volume in USDT
            vol = float(item.get("turnover24h", 0) or 0)
            if bid > 0 and ask > 0:
                result[pair] = (bid, ask, vol)
    return result


async def _async_prescan_spreads_and_volumes(
    session: aiohttp.ClientSession,
    maker_connector: str, taker_connector: str,
    common_pairs: Set[str],
) -> Tuple[List[Tuple[str, float]], Dict[str, float]]:
    """Fetch tickers from both, compute spread and collect average volume."""

    async def fetch_tickers(connector_name: str) -> Dict[str, Tuple[float, float, float]]:
        cn = connector_name.lower()
        if "perpetual" not in cn:
            return {}
        if "binance" in cn:
            return await _async_fetch_binance_tickers(session)
        if "kucoin" in cn:
            return await _async_fetch_kucoin_allTickers(session)
        if "bitget" in cn:
            return await _async_fetch_bitget_tickers(session)
        if "bybit" in cn:
            return await _async_fetch_bybit_tickers(session)
        if cn == "gate_io_perpetual":
            return await _async_fetch_gate_tickers(session)
        return {}

    maker_tickers, taker_tickers = await asyncio.gather(
        fetch_tickers(maker_connector), fetch_tickers(taker_connector)
    )

    spreads: List[Tuple[str, float]] = []
    volumes: Dict[str, float] = {}
    rejected: List[str] = []

    for pair in common_pairs:
        mk = maker_tickers.get(pair)
        tk = taker_tickers.get(pair)
        if mk is None or tk is None:
            continue
        mk_bid, mk_ask, mk_vol = mk
        tk_bid, tk_ask, tk_vol = tk

        # Sanity gate: an implausible mid divergence means the two venues list
        # different assets under the same ticker, not an arb.
        mk_mid = (mk_bid + mk_ask) / 2
        tk_mid = (tk_bid + tk_ask) / 2
        if mk_mid <= 0 or tk_mid <= 0:
            continue
        if abs(mk_mid - tk_mid) / mk_mid > MAX_PRESCAN_DIVERGENCE:
            rejected.append(pair)
            continue

        # Spread calc
        buy_spread = (tk_bid - mk_ask) / mk_ask if mk_ask > 0 else 0
        sell_spread = (mk_bid - tk_ask) / tk_ask if tk_ask > 0 else 0
        best = max(buy_spread, sell_spread)
        if best > 0:
            spreads.append((pair, best))

        # Volume: use average of both exchanges as a proxy for total liquidity
        volumes[pair] = (mk_vol + tk_vol) / 2

    if rejected:
        _log.warning(
            f"[DISCOVERY] Dropped {len(rejected)} pair(s) as likely ticker collisions "
            f"(mid divergence > {MAX_PRESCAN_DIVERGENCE * 100:.0f}%): {', '.join(sorted(rejected)[:10])}"
        )

    spreads.sort(key=lambda x: x[1], reverse=True)
    return spreads, volumes


def filter_pairs_by_volume_percentile(
    common_pairs: Set[str],
    volumes: Dict[str, float],
    top_pct: float,
    bottom_pct: float
) -> Set[str]:
    """Filters common_pairs to keep the 'golden middle' based on 24h volume."""
    if not volumes:
        return common_pairs

    # Only consider pairs for which we actually have volume data
    valid_pairs = [p for p in common_pairs if p in volumes]
    if not valid_pairs:
        return common_pairs

    # Sort pairs by volume descending
    sorted_by_vol = sorted(valid_pairs, key=lambda x: volumes[x], reverse=True)
    total = len(sorted_by_vol)

    top_cutoff = int(total * top_pct)
    bottom_cutoff = int(total * (1 - bottom_pct))

    # Slice the golden middle
    # e.g., if total=100, top_pct=0.15, bottom_pct=0.20
    # top_cutoff = 15, bottom_cutoff = 80
    # Result: sorted_by_vol[15:80] (pairs from rank 16 to 80)
    golden_middle = set(sorted_by_vol[top_cutoff:bottom_cutoff])

    _log.info(
        f"[VOLUME-FILTER] Total common pairs: {total}. "
        f"Removing top {top_pct * 100:.0f}% ({top_cutoff} pairs) "
        f"and bottom {bottom_pct * 100:.0f}% ({total - bottom_cutoff} pairs). "
        f"Kept {len(golden_middle)} pairs."
    )
    return golden_middle


async def async_discover_common_pairs(
    maker_connector: str, taker_connector: str,
    extra_pairs: Optional[Set[str]] = None,
    vol_filter_top: float = 0.0,
    vol_filter_bottom: float = 0.0,
) -> Tuple[Set[str], List[Tuple[str, float]]]:
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
        maker_pairs, taker_pairs = await asyncio.gather(
            _async_fetch_exchange_pairs(maker_connector, session),
            _async_fetch_exchange_pairs(taker_connector, session),
        )
        common = maker_pairs & taker_pairs
        if extra_pairs:
            common |= extra_pairs & maker_pairs & taker_pairs

        spread_rank, volumes = await _async_prescan_spreads_and_volumes(
            session, maker_connector, taker_connector, common
        )

        # Apply volume filter if requested
        if vol_filter_top > 0 or vol_filter_bottom > 0:
            common = filter_pairs_by_volume_percentile(common, volumes, vol_filter_top, vol_filter_bottom)
            # Also filter spread_rank to only include remaining pairs
            spread_rank = [item for item in spread_rank if item[0] in common]

    _log.info(
        f"[DISCOVERY] maker={len(maker_pairs)} taker={len(taker_pairs)} "
        f"common={len(common)} pairs, spread data for {len(spread_rank)}"
    )
    return common, spread_rank


def discover_pairs_sync(
    maker_connector: str, taker_connector: str,
    extra_pairs: Optional[Set[str]] = None,
    vol_filter_top: float = 0.0,
    vol_filter_bottom: float = 0.0,
) -> Tuple[Set[str], List[Tuple[str, float]]]:
    """Runs aiohttp discovery in a background thread with its own event loop."""
    if not AIOHTTP_AVAILABLE:
        raise RuntimeError("aiohttp is required for auto_discover_pairs")

    result: list = [(set(), [])]
    exc: list = [None]

    def _worker():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            result[0] = loop.run_until_complete(
                async_discover_common_pairs(
                    maker_connector, taker_connector, extra_pairs,
                    vol_filter_top, vol_filter_bottom
                )
            )
        except Exception as e:
            exc[0] = e
        finally:
            loop.close()

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    t.join(timeout=30)
    if exc[0] is not None:
        raise exc[0]
    return result[0]
