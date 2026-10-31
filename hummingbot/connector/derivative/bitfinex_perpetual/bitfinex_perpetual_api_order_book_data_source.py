import asyncio
import itertools
import time
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from typing import Any, List, Optional

from hummingbot.connector.constants import s_decimal_NaN
from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_constants as C,
)
from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_order_book import (
    BitfinexOrderBook,
)
from hummingbot.connector.exchange.bitfinex.bitfinex_stream_utils import (
    SequenceTracker,
    check_control,
    configure,
)
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.api_throttler.data_types import RateLimit
from hummingbot.core.data_type.common import TradeType
from hummingbot.core.data_type.funding_info import FundingInfo, FundingInfoUpdate
from hummingbot.core.data_type.order_book_message import (
    OrderBookMessage,
    OrderBookMessageType,
)
from hummingbot.core.data_type.perpetual_api_order_book_data_source import (
    PerpetualAPIOrderBookDataSource,
)
from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest


class BitfinexPerpetualAPIOrderBookDataSource(PerpetualAPIOrderBookDataSource):
    """Publish checksum-verified checkpoints and derivatives status through ordered queues."""

    def __init__(
        self,
        trading_pairs,
        connector,
        api_factory=None,
        domain=C.DEFAULT_DOMAIN,
        throttler: Optional[AsyncThrottler] = None,
    ):
        super().__init__(list(trading_pairs))
        self._connector = connector
        self._api_factory = api_factory
        self._snapshots = {}
        self._validated = set()
        self._received = {}
        self._last_funding_info_received = {}
        self._events = defaultdict(asyncio.Event)
        self._ids = itertools.count(time.time_ns() // 1000)
        self._message_queue[self._diff_messages_queue_key] = asyncio.Queue(maxsize=1000)
        self._message_queue[self._trade_messages_queue_key] = asyncio.Queue(maxsize=1000)
        self._message_queue[self._funding_info_messages_queue_key] = asyncio.Queue(maxsize=1000)
        # Shared connection throttler for all public subscription groups on this connector instance.
        # Note: Local limit enforces max 20 connections / 60 seconds; external shared IP coordination is out of scope.
        self._connection_throttler = throttler or AsyncThrottler(
            rate_limits=[
                RateLimit(
                    limit_id=C.WS_PUBLIC_CONNECTION_LIMIT_ID,
                    limit=C.WS_PUBLIC_CONNECTION_RATE_LIMIT,
                    time_interval=C.WS_PUBLIC_CONNECTION_RATE_INTERVAL,
                )
            ],
            safety_margin_pct=0.0,
            retry_interval=0.05,
        )
        self._stopped = False
        self._group_tasks: List[asyncio.Task] = []

    def is_ready(self):
        for pair in self._trading_pairs:
            message = self._snapshots.get(pair)
            if (
                pair not in self._validated
                or message is None
                or time.monotonic() - self._received.get(pair, 0) > C.STREAM_TIMEOUT
            ):
                return False
            if not message.content["bids"] or not message.content["asks"]:
                return False
            book = self._connector.order_books.get(pair)
            if book is None or book.snapshot_uid < message.update_id:
                return False
            if (
                pair not in self._last_funding_info_received
                or time.monotonic() - self._last_funding_info_received.get(pair, 0) > C.STREAM_TIMEOUT
            ):
                return False
            try:
                info = self._connector.get_funding_info(pair)
            except KeyError:
                return False
            if not self._valid_funding_values(info.mark_price, info.rate, info.next_funding_utc_timestamp):
                return False
        return bool(self._trading_pairs)

    @staticmethod
    def _valid_funding_values(mark_price, rate, next_timestamp):
        return (
            isinstance(mark_price, Decimal)
            and mark_price.is_finite()
            and mark_price > 0
            and isinstance(rate, Decimal)
            and rate.is_finite()
            and isinstance(next_timestamp, int)
            and next_timestamp > time.time()
        )

    def _invalidate(self, pairs):
        for pair in pairs:
            self._validated.discard(pair)
            self._events[pair].clear()
            self._snapshots.pop(pair, None)
            self._last_funding_info_received.pop(pair, None)

    async def get_last_traded_prices(self, trading_pairs, domain=None):
        return await self._connector.get_last_traded_prices(trading_pairs=trading_pairs)

    async def get_funding_info(self, trading_pair: str) -> FundingInfo:
        symbol = await self._connector.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        data = await self._connector._api_get(
            path_url=C.DERIV_STATUS,
            params={"keys": symbol},
            limit_id=C.DERIV_STATUS,
        )
        if not data or not isinstance(data, list):
            raise IOError(f"Empty or malformed derivatives status response for {trading_pair}")
        row = data[0] if isinstance(data[0], list) else data
        if len(row) < 16:
            raise IOError(f"Incomplete derivatives status row for {trading_pair}: {row}")

        try:
            mark_price = Decimal(str(row[15]))
            next_funding_utc_timestamp = int(row[8]) // 1000
            rate = Decimal(str(row[12]))
        except (InvalidOperation, ValueError, TypeError, OverflowError) as error:
            raise IOError(f"Malformed Bitfinex funding values for {trading_pair}") from error
        if row[0] != symbol or not self._valid_funding_values(mark_price, rate, next_funding_utc_timestamp):
            raise IOError(f"Invalid or expired Bitfinex funding values for {trading_pair}")

        return FundingInfo(
            trading_pair=trading_pair,
            index_price=s_decimal_NaN,
            mark_price=mark_price,
            next_funding_utc_timestamp=next_funding_utc_timestamp,
            rate=rate,
        )

    async def _parse_funding_info_message(self, raw_message: Any, message_queue: asyncio.Queue):
        if isinstance(raw_message, FundingInfoUpdate):
            await message_queue.put(raw_message)
        elif isinstance(raw_message, dict):
            update = FundingInfoUpdate(
                trading_pair=raw_message["trading_pair"],
                index_price=Decimal(str(raw_message["index_price"]))
                if raw_message.get("index_price") is not None
                else None,
                mark_price=Decimal(str(raw_message["mark_price"]))
                if raw_message.get("mark_price") is not None
                else None,
                next_funding_utc_timestamp=int(raw_message["next_funding_utc_timestamp"])
                if raw_message.get("next_funding_utc_timestamp") is not None
                else None,
                rate=Decimal(str(raw_message["rate"])) if raw_message.get("rate") is not None else None,
            )
            await message_queue.put(update)

    async def _order_book_snapshot(self, trading_pair):
        while True:
            try:
                await asyncio.wait_for(self._events[trading_pair].wait(), C.STREAM_TIMEOUT)
            except asyncio.TimeoutError:
                self.logger().warning(f"Still awaiting a verified Bitfinex order book for {trading_pair}")
                continue
            snapshot = self._snapshots.get(trading_pair)
            if snapshot is not None:
                return snapshot

    async def listen_for_order_book_diffs(self, ev_loop, output):
        queue = self._message_queue[self._diff_messages_queue_key]
        while True:
            await output.put(await queue.get())

    async def listen_for_order_book_snapshots(self, ev_loop, output):
        await asyncio.Future()

    async def listen_for_trades(self, ev_loop, output):
        queue = self._message_queue[self._trade_messages_queue_key]
        while True:
            await output.put(await queue.get())

    async def listen_for_subscriptions(self):
        self._stopped = False
        groups = [
            self._trading_pairs[i : i + C.PAIRS_PER_CONNECTION]
            for i in range(0, len(self._trading_pairs), C.PAIRS_PER_CONNECTION)
        ]
        self._group_tasks = [asyncio.create_task(self._listen_group(pairs)) for pairs in groups]
        try:
            await asyncio.gather(*self._group_tasks)
        finally:
            self._stopped = True
            for task in self._group_tasks:
                task.cancel()
            await asyncio.gather(*self._group_tasks, return_exceptions=True)
            self._group_tasks.clear()
            self._invalidate(self._trading_pairs)

    async def _listen_group(self, pairs):
        while not self._stopped:
            ws = None
            self._invalidate(pairs)
            try:
                ws = await self._api_factory.get_ws_assistant()
                if self._stopped:
                    break
                async with self._connection_throttler.execute_task(limit_id=C.WS_PUBLIC_CONNECTION_LIMIT_ID):
                    if self._stopped:
                        break
                    await ws.connect(ws_url=C.PUBLIC_WS_URL, ping_timeout=20, message_timeout=C.STREAM_TIMEOUT)
                await configure(ws, C.WS_FLAGS)
                channels, books = {}, {}
                sequence = SequenceTracker()
                for pair in pairs:
                    symbol = await self._connector.exchange_symbol_associated_to_pair(trading_pair=pair)
                    # Subscribe to book and trades
                    for channel in ("book", "trades"):
                        payload = {"event": "subscribe", "channel": channel, "symbol": symbol}
                        if channel == "book":
                            payload.update(prec="P0", freq="F0", len=str(C.BOOK_DEPTH))
                        await ws.send(WSJSONRequest(payload=payload))
                    # Subscribe to derivatives status channel
                    status_payload = {"event": "subscribe", "channel": "status", "key": f"deriv:{symbol}"}
                    await ws.send(WSJSONRequest(payload=status_payload))

                async for response in ws.iter_messages():
                    if self._stopped:
                        break
                    self._process_message(response.data, sequence, channels, books, pairs)
                raise ConnectionError("Bitfinex perpetual public stream ended")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.logger().warning(f"Bitfinex perpetual public stream restarting: {error}")
            finally:
                self._invalidate(pairs)
                if ws is not None:
                    try:
                        await ws.disconnect()
                    except asyncio.CancelledError:
                        raise
                    except Exception as error:
                        self.logger().warning(f"Error disconnecting public websocket assistant: {error}")
            if self._stopped:
                break
            await self._sleep(5)

    def _process_message(self, data, sequence, channels, books, pairs):
        if isinstance(data, dict):
            check_control(data)
            if data.get("event") == "subscribed":
                chan_type = data.get("channel")
                if chan_type in ("book", "trades"):
                    symbol = data.get("symbol")
                elif chan_type == "status":
                    key = data.get("key", "")
                    symbol = key.replace("deriv:", "") if key.startswith("deriv:") else key
                else:
                    raise ConnectionError(f"Unexpected Bitfinex subscription channel {chan_type}")

                pair = next((p for p in pairs if self._connector._pair_for_public_symbol(symbol) == p), None)
                if pair is None:
                    raise ConnectionError(f"Unexpected Bitfinex subscription for symbol {symbol}")

                channels[int(data["chanId"])] = (chan_type, pair)
                if chan_type == "book":
                    books[pair] = BitfinexOrderBook()
            return

        sequence.check(data)
        if data[0] not in channels:
            raise ConnectionError("Unknown Bitfinex channel")
        channel, pair = channels[data[0]]

        if channel == "book":
            self._received[pair] = time.monotonic()
        body = data[1]
        if body == "hb":
            return

        if channel == "book":
            book = books[pair]
            if body == "cs":
                if not book.initialized or book.checksum() != (int(data[2]) & 0xFFFFFFFF):
                    self._invalidate(pairs)
                    raise ConnectionError(f"Bitfinex checksum mismatch for {pair}")
                bids, asks = book.levels()
                message = OrderBookMessage(
                    OrderBookMessageType.SNAPSHOT,
                    {"trading_pair": pair, "update_id": next(self._ids), "bids": bids, "asks": asks},
                    time.time(),
                )
                self._message_queue[self._diff_messages_queue_key].put_nowait(message)
                self._snapshots[pair] = message
                self._validated.add(pair)
                self._events[pair].set()
            elif isinstance(body, list):
                if not body or isinstance(body[0], list):
                    book.snapshot(body)
                elif book.initialized:
                    book.update(body)
                else:
                    raise ConnectionError("Book diff before snapshot")

        elif channel == "trades":
            if body == "te":
                trade_id, mts, amount, price = data[2][:4]
                message = OrderBookMessage(
                    OrderBookMessageType.TRADE,
                    {
                        "trading_pair": pair,
                        "trade_id": str(trade_id),
                        "update_id": next(self._ids),
                        "trade_type": float(TradeType.BUY.value if amount > 0 else TradeType.SELL.value),
                        "amount": abs(amount),
                        "price": price,
                    },
                    mts / 1000,
                )
                self._message_queue[self._trade_messages_queue_key].put_nowait(message)

        elif channel == "status":
            # WS status payload: [mts, null, deriv_price, spot_price, null, insurance, null,
            # next_funding_evt_mts, next_funding_accrued, next_funding_step, null, current_funding,
            # null, null, mark_price, ...]
            self._last_funding_info_received.pop(pair, None)
            if isinstance(body, list) and len(body) >= 15:
                try:
                    next_funding_utc_timestamp = int(body[7]) // 1000
                    rate = Decimal(str(body[11]))
                    mark_price = Decimal(str(body[14]))
                except (InvalidOperation, ValueError, TypeError, OverflowError):
                    self.logger().warning(f"Ignoring malformed Bitfinex funding status for {pair}")
                    return
                if not self._valid_funding_values(mark_price, rate, next_funding_utc_timestamp):
                    self.logger().warning(f"Ignoring invalid or expired Bitfinex funding status for {pair}")
                    return

                funding_update = FundingInfoUpdate(
                    trading_pair=pair,
                    index_price=s_decimal_NaN,
                    mark_price=mark_price,
                    next_funding_utc_timestamp=next_funding_utc_timestamp,
                    rate=rate,
                )
                self._message_queue[self._funding_info_messages_queue_key].put_nowait(funding_update)
                self._last_funding_info_received[pair] = time.monotonic()

    async def subscribe_to_trading_pair(self, trading_pair):
        raise NotImplementedError("Restart the connector to change its Bitfinex pair set")

    async def unsubscribe_from_trading_pair(self, trading_pair):
        raise NotImplementedError("Restart the connector to change its Bitfinex pair set")
