"""Read-only public perpetual market-data smoke test. No credentials and no order endpoint calls."""

import asyncio
import json
import logging
import time

from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_derivative import (
    BitfinexPerpetualDerivative,
)


async def main():
    logging.basicConfig(level=logging.INFO, force=True)
    pairs = ["BTC-USDT", "ETH-USDT"]
    exchange = BitfinexPerpetualDerivative("", "", trading_pairs=pairs, trading_required=False)
    started = time.monotonic()
    try:
        await exchange._update_trading_rules()
        await exchange.start_network()
        async with asyncio.timeout(60):
            while not exchange.ready:
                await asyncio.sleep(0.05)
        first_ready = time.monotonic() - started
        for pair in pairs:
            book = exchange.order_books[pair]
            assert 0 < book.get_price(False) < book.get_price(True)
            f_info = exchange.get_funding_info(pair)
            assert f_info.index_price.is_nan()
            assert f_info.mark_price > 0
            assert f_info.rate is not None
            assert f_info.next_funding_utc_timestamp > 0

        samples = []
        for _ in range(100):
            samples.append(exchange.ready)
            await asyncio.sleep(0.05)

        async with asyncio.timeout(20):
            while not exchange.ready:
                await asyncio.sleep(0.01)

        old_uids = {pair: exchange._orderbook_ds._snapshots[pair].update_id for pair in pairs}
        original_process = exchange._orderbook_ds._process_message
        injected = False

        def inject_one_bad_crc(data, *args):
            nonlocal injected
            if not injected and isinstance(data, list) and len(data) > 2 and data[1] == "cs":
                data = list(data)
                data[2] = int(data[2]) ^ 1
                injected = True
            return original_process(data, *args)

        exchange._orderbook_ds._process_message = inject_one_bad_crc
        async with asyncio.timeout(50):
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
                    "funding_info": {
                        p: {
                            "index_price": str(exchange.get_funding_info(p).index_price),
                            "mark_price": str(exchange.get_funding_info(p).mark_price),
                            "rate": str(exchange.get_funding_info(p).rate),
                            "next_funding_utc_timestamp": exchange.get_funding_info(p).next_funding_utc_timestamp,
                        }
                        for p in pairs
                    },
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
        await exchange.stop_network()
        others = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        for task in others:
            task.cancel()
        await asyncio.gather(*others, return_exceptions=True)
        await exchange._web_assistants_factory.close()


if __name__ == "__main__":
    asyncio.run(main())
