import asyncio
import itertools
import time
from collections import defaultdict

from hummingbot.connector.exchange.bitfinex import bitfinex_constants as C
from hummingbot.connector.exchange.bitfinex.bitfinex_order_book import BitfinexOrderBook
from hummingbot.connector.exchange.bitfinex.bitfinex_stream_utils import (
    SequenceTracker,
    check_control,
    configure,
)
from hummingbot.core.data_type.common import TradeType
from hummingbot.core.data_type.order_book_message import (
    OrderBookMessage,
    OrderBookMessageType,
)
from hummingbot.core.data_type.order_book_tracker_data_source import (
    OrderBookTrackerDataSource,
)
from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest


class BitfinexAPIOrderBookDataSource(OrderBookTrackerDataSource):
    """Publish checksum-verified checkpoints through ONE ordered queue, avoiding snapshot/diff races."""

    def __init__(self, trading_pairs, connector, api_factory, domain=C.DEFAULT_DOMAIN):
        super().__init__(list(trading_pairs))
        self._connector = connector
        self._api_factory = api_factory
        self._snapshots = {}
        self._validated = set()
        self._received = {}
        self._events = defaultdict(asyncio.Event)
        self._ids = itertools.count(time.time_ns() // 1000)
        self._message_queue[self._diff_messages_queue_key] = asyncio.Queue(maxsize=1000)
        self._message_queue[self._trade_messages_queue_key] = asyncio.Queue(maxsize=1000)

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
        return bool(self._trading_pairs)

    def _invalidate(self, pairs):
        for pair in pairs:
            self._validated.discard(pair)
            self._events[pair].clear()
            self._snapshots.pop(pair, None)

    async def get_last_traded_prices(self, trading_pairs, domain=None):
        return await self._connector.get_last_traded_prices(trading_pairs=trading_pairs)

    async def _order_book_snapshot(self, trading_pair):
        # The WS snapshot and its deltas share a sequence. Mixing a REST snapshot cannot guarantee that.
        await asyncio.wait_for(self._events[trading_pair].wait(), C.STREAM_TIMEOUT)
        return self._snapshots[trading_pair]

    async def listen_for_order_book_diffs(self, ev_loop, output):
        queue = self._message_queue[self._diff_messages_queue_key]
        while True:
            await output.put(await queue.get())

    async def listen_for_order_book_snapshots(self, ev_loop, output):
        # Checkpoints travel through the diff router, in the same order as each other.
        await asyncio.Future()

    async def listen_for_trades(self, ev_loop, output):
        queue = self._message_queue[self._trade_messages_queue_key]
        while True:
            await output.put(await queue.get())

    async def listen_for_subscriptions(self):
        groups = [
            self._trading_pairs[i : i + C.PAIRS_PER_CONNECTION]
            for i in range(0, len(self._trading_pairs), C.PAIRS_PER_CONNECTION)
        ]
        tasks = [asyncio.create_task(self._listen_group(pairs)) for pairs in groups]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self._invalidate(self._trading_pairs)

    async def _listen_group(self, pairs):
        while True:
            ws = None
            self._invalidate(pairs)
            try:
                ws = await self._api_factory.get_ws_assistant()
                await ws.connect(ws_url=C.PUBLIC_WS_URL, ping_timeout=20, message_timeout=C.STREAM_TIMEOUT)
                await configure(ws, C.WS_FLAGS)
                channels, books = {}, {}
                sequence = SequenceTracker()
                for pair in pairs:
                    symbol = await self._connector.exchange_symbol_associated_to_pair(trading_pair=pair)
                    for channel in ("book", "trades"):
                        payload = {"event": "subscribe", "channel": channel, "symbol": symbol}
                        if channel == "book":
                            payload.update(prec="P0", freq="F0", len=str(C.BOOK_DEPTH))
                        await ws.send(WSJSONRequest(payload=payload))
                async for response in ws.iter_messages():
                    self._process_message(response.data, sequence, channels, books, pairs)
                raise ConnectionError("Bitfinex public stream ended")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.logger().warning(f"Bitfinex public stream restarting: {error}")
            finally:
                self._invalidate(pairs)
                if ws is not None:
                    await ws.disconnect()
            await self._sleep(5)

    def _process_message(self, data, sequence, channels, books, pairs):
        if isinstance(data, dict):
            check_control(data)
            if data.get("event") == "subscribed":
                pair = next(
                    (p for p in pairs if self._connector._pair_for_public_symbol(data.get("symbol")) == p), None
                )
                if pair is None or data.get("channel") not in ("book", "trades"):
                    raise ConnectionError("Unexpected Bitfinex subscription")
                channels[int(data["chanId"])] = (data["channel"], pair)
                if data["channel"] == "book":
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
                # The published checkpoint stays verified while newer, unpublished levels are accumulated.
                if not body or isinstance(body[0], list):
                    book.snapshot(body)
                elif book.initialized:
                    book.update(body)
                else:
                    raise ConnectionError("Book diff before snapshot")
        elif body == "te":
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

    async def subscribe_to_trading_pair(self, trading_pair):
        raise NotImplementedError("Restart the connector to change its Bitfinex pair set")

    async def unsubscribe_from_trading_pair(self, trading_pair):
        raise NotImplementedError("Restart the connector to change its Bitfinex pair set")
