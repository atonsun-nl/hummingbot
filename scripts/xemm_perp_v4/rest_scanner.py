"""
XEMM Perp Tiered Scanner v4 — Background REST Scanner.

Periodically polls bookTicker endpoints for REST-tier pairs,
maintains ticker cache shared with SpreadEngine.
"""

import asyncio
import logging
import time
from decimal import Decimal
from typing import Callable, Dict, List, Optional, Tuple

from .discovery import _aiohttp_get_json, fetch_lighter_tickers, parse_gate_perp_tickers
from .execution_math import is_lighter, quote_to_usdt, venue_pair

try:
    import aiohttp
    AIOHTTP_AVAILABLE = True
except ImportError:
    AIOHTTP_AVAILABLE = False

_log = logging.getLogger(__name__)


class RestScanner:
    """Background REST scanner for REST-tier pairs."""

    def __init__(self, config, connectors: dict, logger, symbol_map: dict):
        self.config = config
        self.connectors = connectors
        self.logger = logger
        self.symbol_map = symbol_map  # shared with SpreadEngine

        self.rest_session: Optional[aiohttp.ClientSession] = None
        self.rest_scan_task: Optional[asyncio.Task] = None
        self.rest_scan_restart_ts: float = 0
        self.last_rest_scan_ts: float = 0.0
        self.rest_errors: int = 0
        self.rest_cache_lock = asyncio.Lock()
        self.rest_ticker_cache: Dict[str, Dict[str, Tuple[Decimal, Decimal]]] = {}

    async def resolve_exchange_symbol(self, connector_name: str, trading_pair: str) -> str:
        key = (connector_name, trading_pair)
        if key in self.symbol_map:
            return self.symbol_map[key]
        connector = self.connectors.get(connector_name)
        if connector and hasattr(connector, 'exchange_symbol_associated_to_pair'):
            try:
                sym = await connector.exchange_symbol_associated_to_pair(venue_pair(connector_name, trading_pair))
                if sym:
                    self.symbol_map[key] = sym
                    return sym
            except Exception:
                pass
        # Deliberately not cached: this guess is wrong on venues that suffix
        # their symbols (KuCoin's ANIME-USDT is ANIMEUSDTM). Caching it while
        # the connector is still warming up would poison the map permanently.
        if is_lighter(connector_name):
            return trading_pair.rsplit("-", 1)[0]
        return trading_pair.replace("-", "")

    async def start_scan_loop(self, rest_universe: List[str], is_stop_triggered: Callable[[], bool]):
        if not AIOHTTP_AVAILABLE:
            self.logger.warning("[REST SCAN] aiohttp not installed - REST discovery disabled.")
            return
        self.logger.info(
            f"[REST SCAN] Starting background scanner for "
            f"{len(rest_universe)} pairs, interval={self.config.rest_scan_interval}s"
        )
        while not is_stop_triggered():
            try:
                await self._fetch_rest_tickers(rest_universe)
            except Exception as e:
                self.rest_errors += 1
                self.logger.error(f"[REST SCAN] Error: {e}")
            await asyncio.sleep(self.config.rest_scan_interval)

    async def _fetch_rest_tickers(self, rest_universe: List[str]):
        if not rest_universe:
            return
        if self.rest_session is None or self.rest_session.closed:
            timeout = aiohttp.ClientTimeout(total=15)
            self.rest_session = aiohttp.ClientSession(timeout=timeout)

        maker_cache: Dict[str, Tuple[Decimal, Decimal]] = {}
        taker_cache: Dict[str, Tuple[Decimal, Decimal]] = {}

        try:
            maker_data, taker_data = await asyncio.gather(
                self._fetch_exchange_tickers(self.config.maker_connector, rest_universe),
                self._fetch_exchange_tickers(self.config.taker_connector, rest_universe),
            )
            if maker_data:
                maker_cache = maker_data
            if taker_data:
                taker_cache = taker_data
        except Exception as e:
            self.logger.debug(f"[REST SCAN] Fetch failed: {e}")

        async with self.rest_cache_lock:
            self.rest_ticker_cache = {
                self.config.maker_connector: maker_cache,
                self.config.taker_connector: taker_cache,
            }
            self.last_rest_scan_ts = time.time()

    async def _fetch_exchange_tickers(
        self, connector_name: str, rest_universe: List[str]
    ) -> Dict[str, Tuple[Decimal, Decimal]]:
        cn_lower = connector_name.lower()
        if is_lighter(cn_lower):
            return await self._fetch_lighter_perp_tickers(connector_name, rest_universe)
        if "binance" in cn_lower and "perpetual" in cn_lower:
            return await self._fetch_binance_perp_tickers(connector_name, rest_universe)
        elif "kucoin" in cn_lower and "perpetual" in cn_lower:
            return await self._fetch_kucoin_perp_tickers(connector_name, rest_universe)
        elif "bitget" in cn_lower and "perpetual" in cn_lower:
            return await self._fetch_bitget_perp_tickers(connector_name, rest_universe)
        elif "bybit" in cn_lower and "perpetual" in cn_lower:
            return await self._fetch_bybit_perp_tickers(connector_name, rest_universe)
        elif cn_lower == "gate_io_perpetual":
            return await self._fetch_gate_perp_tickers(connector_name, rest_universe)
        else:
            self.logger.debug(f"[REST SCAN] No REST parser for {connector_name}, skipping")
            return {}

    async def _fetch_lighter_perp_tickers(
        self, connector_name: str, rest_universe: List[str]
    ) -> Dict[str, Tuple[Decimal, Decimal]]:
        connector = self.connectors[connector_name]
        markets = []
        for pair in rest_universe:
            try:
                market = connector.market_info_for_trading_pair(venue_pair(connector_name, pair))
            except KeyError:
                continue
            self.symbol_map[(connector_name, pair)] = market.exchange_symbol
            markets.append(market)
        rows = await fetch_lighter_tickers(connector_name, markets)
        return {symbol: values[:2] for symbol, values in rows.items()}

    async def _fetch_gate_perp_tickers(
        self, connector_name: str, rest_universe: List[str]
    ) -> Dict[str, Tuple[Decimal, Decimal]]:
        data = await _aiohttp_get_json(self.rest_session, "https://api.gateio.ws/api/v4/futures/usdt/tickers")
        rows = parse_gate_perp_tickers(data)
        result = {}
        for pair in rest_universe:
            symbol = await self.resolve_exchange_symbol(connector_name, pair)
            if symbol in rows:
                self.symbol_map[(connector_name, pair)] = symbol
                result[symbol] = rows[symbol][:2]
        return result

    async def _fetch_binance_perp_tickers(
        self, connector_name: str, rest_universe: List[str]
    ) -> Dict[str, Tuple[Decimal, Decimal]]:
        result: Dict[str, Tuple[Decimal, Decimal]] = {}
        url = "https://fapi.binance.com/fapi/v1/ticker/bookTicker"
        try:
            async with self.rest_session.get(url) as resp:
                if resp.status != 200:
                    self.logger.warning(f"[REST SCAN] Binance bookTicker HTTP {resp.status}")
                    return result
                data = await resp.json()
        except Exception as e:
            self.logger.debug(f"[REST SCAN] Binance fetch error: {e}")
            return result

        target_symbols = set()
        for pair in rest_universe:
            exchange_sym = await self.resolve_exchange_symbol(connector_name, pair)
            target_symbols.add(exchange_sym)

        for item in data:
            sym = item.get("symbol", "")
            if sym not in target_symbols:
                continue
            try:
                bid = Decimal(item.get("bidPrice", "0"))
                ask = Decimal(item.get("askPrice", "0"))
                if bid > 0 and ask > 0:
                    result[sym] = (bid, ask)
            except Exception:
                continue
        return result

    async def _fetch_kucoin_perp_tickers(
        self, connector_name: str, rest_universe: List[str]
    ) -> Dict[str, Tuple[Decimal, Decimal]]:
        result: Dict[str, Tuple[Decimal, Decimal]] = {}
        url = "https://api-futures.kucoin.com/api/v1/allTickers"
        try:
            async with self.rest_session.get(url) as resp:
                if resp.status != 200:
                    self.logger.warning(f"[REST SCAN] KuCoin allTickers HTTP {resp.status}")
                    return result
                payload = await resp.json()
        except Exception as e:
            self.logger.debug(f"[REST SCAN] KuCoin fetch error: {e}")
            return result

        if not isinstance(payload, dict) or payload.get("code") != "200000":
            self.logger.debug(
                f"[REST SCAN] KuCoin API error: code={payload.get('code') if isinstance(payload, dict) else 'N/A'}"
            )
            return result
        data = payload.get("data", [])
        if not data:
            return result

        target_symbols = set()
        for pair in rest_universe:
            exchange_sym = await self.resolve_exchange_symbol(connector_name, pair)
            target_symbols.add(exchange_sym)

        for item in data:
            sym = item.get("symbol", "")
            if sym not in target_symbols:
                continue
            try:
                bid = Decimal(str(item.get("bestBidPrice", "0") or "0"))
                ask = Decimal(str(item.get("bestAskPrice", "0") or "0"))
                if bid > 0 and ask > 0:
                    result[sym] = (bid, ask)
            except Exception:
                continue
        return result

    async def _fetch_bitget_perp_tickers(
        self, connector_name: str, rest_universe: List[str]
    ) -> Dict[str, Tuple[Decimal, Decimal]]:
        result: Dict[str, Tuple[Decimal, Decimal]] = {}
        url = "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES"
        try:
            async with self.rest_session.get(url) as resp:
                if resp.status != 200:
                    self.logger.warning(f"[REST SCAN] Bitget tickers HTTP {resp.status}")
                    return result
                payload = await resp.json()
        except Exception as e:
            self.logger.debug(f"[REST SCAN] Bitget fetch error: {e}")
            return result

        if not isinstance(payload, dict) or payload.get("code") != "00000":
            self.logger.debug(
                f"[REST SCAN] Bitget API error: code={payload.get('code') if isinstance(payload, dict) else 'N/A'}"
            )
            return result
        data = payload.get("data", [])
        if not data:
            return result

        target_symbols = set()
        for pair in rest_universe:
            exchange_sym = await self.resolve_exchange_symbol(connector_name, pair)
            target_symbols.add(exchange_sym)

        for item in data:
            sym = item.get("symbol", "")
            if sym not in target_symbols:
                continue
            try:
                bid = Decimal(str(item.get("bidPr", "0") or "0"))
                ask = Decimal(str(item.get("askPr", "0") or "0"))
                if bid > 0 and ask > 0:
                    result[sym] = (bid, ask)
            except Exception:
                continue
        return result

    async def _fetch_bybit_perp_tickers(
        self, connector_name: str, rest_universe: List[str]
    ) -> Dict[str, Tuple[Decimal, Decimal]]:
        result: Dict[str, Tuple[Decimal, Decimal]] = {}
        url = "https://api.bybit.com/v5/market/tickers?category=linear"
        try:
            async with self.rest_session.get(url) as resp:
                if resp.status != 200:
                    self.logger.warning(f"[REST SCAN] Bybit tickers HTTP {resp.status}")
                    return result
                payload = await resp.json()
        except Exception as e:
            self.logger.debug(f"[REST SCAN] Bybit fetch error: {e}")
            return result

        if not isinstance(payload, dict) or payload.get("retCode") != 0:
            self.logger.debug(
                f"[REST SCAN] Bybit API error: retCode={payload.get('retCode') if isinstance(payload, dict) else 'N/A'}"
            )
            return result
        data = (payload.get("result") or {}).get("list", [])
        if not data:
            return result

        target_symbols = set()
        for pair in rest_universe:
            exchange_sym = await self.resolve_exchange_symbol(connector_name, pair)
            target_symbols.add(exchange_sym)

        for item in data:
            sym = item.get("symbol", "")
            if sym not in target_symbols:
                continue
            try:
                bid = Decimal(str(item.get("bid1Price", "0") or "0"))
                ask = Decimal(str(item.get("ask1Price", "0") or "0"))
                if bid > 0 and ask > 0:
                    result[sym] = (bid, ask)
            except Exception:
                continue
        return result

    async def calculate_spread_from_rest(
        self, trading_pair: str,
    ) -> Optional[Tuple[Decimal, Decimal, Decimal, Decimal]]:
        maker_cn = self.config.maker_connector
        taker_cn = self.config.taker_connector
        maker_cache = self.rest_ticker_cache.get(maker_cn, {})
        taker_cache = self.rest_ticker_cache.get(taker_cn, {})

        maker_sym = await self.resolve_exchange_symbol(maker_cn, trading_pair)
        taker_sym = await self.resolve_exchange_symbol(taker_cn, trading_pair)

        maker_data = maker_cache.get(maker_sym)
        taker_data = taker_cache.get(taker_sym)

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
        taker_mid = (taker_bid + taker_ask) / Decimal("2")

        if maker_mid <= 0 or taker_mid <= 0:
            return None

        divergence = abs(maker_mid - taker_mid) / maker_mid
        if divergence > self.config.max_mark_divergence_pct:
            return None

        if maker_ask <= 0 or taker_ask <= 0:
            return None
        buy_spread = (taker_bid - maker_ask) / maker_ask
        sell_spread = (maker_bid - taker_ask) / taker_ask
        best_spread = max(buy_spread, sell_spread)
        return best_spread, buy_spread, sell_spread, maker_mid

    def get_ticker_data(self, connector_name: str) -> Dict[str, Tuple[Decimal, Decimal]]:
        return self.rest_ticker_cache.get(connector_name, {})

    async def stop(self):
        if self.rest_scan_task and not self.rest_scan_task.done():
            self.rest_scan_task.cancel()
            self.rest_scan_task = None
        if self.rest_session is not None and not self.rest_session.closed:
            await self.rest_session.close()
            self.rest_session = None
