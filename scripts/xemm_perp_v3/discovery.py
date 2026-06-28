"""
XEMM Perp Tiered Scanner v3 — Auto-Discovery of USDT Perpetual Pairs.

Async fetch via aiohttp, sync wrapper for init_markets.
"""

import asyncio
import logging
import threading
from typing import Dict, List, Optional, Set, Tuple

try:
    import aiohttp
    AIOHTTP_AVAILABLE = True
except ImportError:
    AIOHTTP_AVAILABLE = False

_log = logging.getLogger("hummingbot.strategy.xemm_perp_v3.discovery")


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
            if base:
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
            if base:
                base = "BTC" if base == "XBT" else base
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
            if base:
                pairs.add(f"{base}-USDT")
    return pairs


async def _async_fetch_exchange_pairs(connector_name: str, session: aiohttp.ClientSession) -> Set[str]:
    cn = connector_name.lower()
    if "binance" in cn and "perpetual" in cn:
        return await _async_fetch_binance_perp_pairs(session)
    if "kucoin" in cn and "perpetual" in cn:
        return await _async_fetch_kucoin_perp_pairs(session)
    if "bitget" in cn and "perpetual" in cn:
        return await _async_fetch_bitget_perp_pairs(session)
    _log.warning(f"[DISCOVERY] No parser for {connector_name}")
    return set()


# --- Prescan spread helpers (used during discovery phase) ---

async def _async_fetch_binance_tickers(session: aiohttp.ClientSession) -> Dict[str, Tuple[float, float, float]]:
    result = {}
    # Use 24hr ticker to get both price and volume
    data = await _aiohttp_get_json(session, "https://fapi.binance.com/fapi/v1/ticker/24hr")
    if isinstance(data, list):
        for t in data:
            sym = t.get("symbol", "")
            if sym.endswith("USDT"):
                base = sym[:-4]
                pair = f"{base}-USDT"
                bid = float(t.get("bidPrice", 0) or 0)
                ask = float(t.get("askPrice", 0) or 0)
                # quoteVolume is in USDT
                vol = float(t.get("quoteVolume", 0) or 0)
                if bid > 0 and ask > 0:
                    result[pair] = (bid, ask, vol)
    return result


async def _async_fetch_kucoin_allTickers(session: aiohttp.ClientSession) -> Dict[str, Tuple[float, float, float]]:
    result = {}
    data = await _aiohttp_get_json(session, "https://api-futures.kucoin.com/api/v1/allTickers")
    if isinstance(data, dict) and data.get("code") == "200000":
        for item in data.get("data", []):
            sym = item.get("symbol", "")
            if sym.endswith("USDT"):
                base = sym[:-4]
                pair = f"{base}-USDT"
                bid = float(item.get("bestBidPrice", 0) or 0)
                ask = float(item.get("bestAskPrice", 0) or 0)
                # turnover is usually quote volume in USDT for Kucoin Futures
                vol = float(item.get("turnover", 0) or 0)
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
            base = item.get("baseCoin", "")
            pair = f"{base}-USDT"
            bid = float(item.get("bidPr", 0) or 0)
            ask = float(item.get("askPr", 0) or 0)
            # quoteVolume is volume in USDT
            vol = float(item.get("quoteVolume", 0) or 0)
            if bid > 0 and ask > 0:
                result[pair] = (bid, ask, vol)
    return result


async def _async_prescan_spreads_and_volumes(
    session: aiohttp.ClientSession,
    maker_connector: str, taker_connector: str,
    common_pairs: Set[str],
) -> Tuple[List[Tuple[str, float]], Dict[str, float]]:
    """Fetch tickers from both, compute spread and collect average volume."""
    maker_tickers: Dict[str, Tuple[float, float, float]] = {}
    taker_tickers: Dict[str, Tuple[float, float, float]] = {}

    async def fetch_maker():
        nonlocal maker_tickers
        cn = maker_connector.lower()
        if "binance" in cn and "perpetual" in cn:
            maker_tickers = await _async_fetch_binance_tickers(session)
        elif "kucoin" in cn and "perpetual" in cn:
            maker_tickers = await _async_fetch_kucoin_allTickers(session)
        elif "bitget" in cn and "perpetual" in cn:
            maker_tickers = await _async_fetch_bitget_tickers(session)

    async def fetch_taker():
        nonlocal taker_tickers
        cn = taker_connector.lower()
        if "binance" in cn and "perpetual" in cn:
            taker_tickers = await _async_fetch_binance_tickers(session)
        elif "kucoin" in cn and "perpetual" in cn:
            taker_tickers = await _async_fetch_kucoin_allTickers(session)
        elif "bitget" in cn and "perpetual" in cn:
            taker_tickers = await _async_fetch_bitget_tickers(session)

    await asyncio.gather(fetch_maker(), fetch_taker())

    spreads: List[Tuple[str, float]] = []
    volumes: Dict[str, float] = {}

    for pair in common_pairs:
        mk = maker_tickers.get(pair)
        tk = taker_tickers.get(pair)
        if mk is None or tk is None:
            continue
        mk_bid, mk_ask, mk_vol = mk
        tk_bid, tk_ask, tk_vol = tk

        # Spread calc
        buy_spread = (tk_bid - mk_ask) / mk_ask if mk_ask > 0 else 0
        sell_spread = (mk_bid - tk_ask) / tk_ask if tk_ask > 0 else 0
        best = max(buy_spread, sell_spread)
        if best > 0:
            spreads.append((pair, best))

        # Volume: use average of both exchanges as a proxy for total liquidity
        volumes[pair] = (mk_vol + tk_vol) / 2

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
        f"Removing top {top_pct*100:.0f}% ({top_cutoff} pairs) "
        f"and bottom {bottom_pct*100:.0f}% ({total - bottom_cutoff} pairs). "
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

