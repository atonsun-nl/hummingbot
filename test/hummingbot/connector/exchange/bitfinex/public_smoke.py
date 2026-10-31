"""Read-only public market-data smoke test. No credentials and no order endpoint calls."""

import asyncio
import json
import logging
import time

from hummingbot.connector.exchange.bitfinex.bitfinex_exchange import BitfinexExchange


async def main():
    logging.basicConfig(level=logging.INFO, force=True)
    pairs = ["BTC-USDT", "ETH-USDT"]
    exchange = BitfinexExchange("", "", trading_pairs=pairs, trading_required=False)
    started = time.monotonic()
    try:
        await exchange._update_trading_rules()
        exchange.order_book_tracker.start()
        async with asyncio.timeout(50):
            while not exchange.ready:
                await asyncio.sleep(0.05)
        first_ready = time.monotonic() - started
        for pair in pairs:
            book = exchange.order_books[pair]
            assert 0 < book.get_price(False) < book.get_price(True)
        samples = []
        for _ in range(100):
            samples.append(exchange.ready)
            await asyncio.sleep(0.05)
        # Readiness can briefly be false while a verified checkpoint reaches the HB tracker.
        async with asyncio.timeout(20):
            while not exchange.ready:
                await asyncio.sleep(0.01)
        old_uids = {pair: exchange._orderbook_ds._snapshots[pair].update_id for pair in pairs}
        original_process = exchange._orderbook_ds._process_message
        injected = False

        def inject_one_bad_crc(data, *args):
            nonlocal injected
            if not injected and isinstance(data, list) and data[1] == "cs":
                data = list(data)
                data[2] = int(data[2]) ^ 1
                injected = True
            return original_process(data, *args)

        exchange._orderbook_ds._process_message = inject_one_bad_crc
        async with asyncio.timeout(45):
            while not injected:
                await asyncio.sleep(0.01)
            assert not exchange.ready
            while not exchange.ready:
                await asyncio.sleep(0.05)
        assert all(exchange._orderbook_ds._snapshots[p].update_id > old_uids[p] for p in pairs)
        print(
            json.dumps(
                {
                    "public_only": True,
                    "first_ready_seconds": round(first_ready, 3),
                    "ready_fraction": sum(samples) / len(samples),
                    "injected_crc_fault_recovered": True,
                    "status": exchange.status_dict,
                    "books": {
                        p: {
                            "bid": exchange.order_books[p].get_price(False),
                            "ask": exchange.order_books[p].get_price(True),
                            "verified_uid": exchange._orderbook_ds._snapshots[p].update_id,
                        }
                        for p in pairs
                    },
                }
            ),
            flush=True,
        )
    except Exception:
        print(
            json.dumps(
                {
                    "status": exchange.status_dict,
                    "verified_pairs": list(exchange._orderbook_ds._validated),
                    "books": list(exchange.order_books),
                }
            ),
            flush=True,
        )
        raise
    finally:
        exchange.order_book_tracker.stop()
        # Clean up all stream tasks and aiohttp clients created by this standalone smoke process.
        others = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        for task in others:
            task.cancel()
        await asyncio.gather(*others, return_exceptions=True)
        await exchange._web_assistants_factory.close()


if __name__ == "__main__":
    asyncio.run(main())
