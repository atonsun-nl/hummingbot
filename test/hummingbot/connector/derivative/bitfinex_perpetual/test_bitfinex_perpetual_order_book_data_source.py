import asyncio
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_constants as C,
)
from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source import (
    BitfinexPerpetualAPIOrderBookDataSource,
)
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.api_throttler.data_types import RateLimit


class BitfinexPerpetualOrderBookDataSourceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connector = MagicMock()
        self.connector.order_books = {}
        self.connector._pair_for_public_symbol.side_effect = lambda s: s.replace("t", "").replace("F0:USTF0", "-USDT")
        self.connector.exchange_symbol_associated_to_pair = AsyncMock(
            side_effect=lambda trading_pair: f"t{trading_pair.replace('-', '')}F0:USTF0"
        )
        self.api_factory = MagicMock()

        self.throttler = AsyncThrottler(
            rate_limits=[
                RateLimit(
                    limit_id=C.WS_PUBLIC_CONNECTION_LIMIT_ID,
                    limit=C.WS_PUBLIC_CONNECTION_RATE_LIMIT,
                    time_interval=C.WS_PUBLIC_CONNECTION_RATE_INTERVAL,
                )
            ],
            safety_margin_pct=0.0,
            retry_interval=0.01,
        )

        # 16 trading pairs -> 2 groups of 8 pairs
        self.trading_pairs = [f"PAIR{i}-USDT" for i in range(16)]
        self.ds = BitfinexPerpetualAPIOrderBookDataSource(
            trading_pairs=self.trading_pairs,
            connector=self.connector,
            api_factory=self.api_factory,
            throttler=self.throttler,
        )

    async def asyncTearDown(self):
        self.ds._stopped = True
        for task in self.ds._group_tasks:
            task.cancel()
        if self.ds._group_tasks:
            await asyncio.gather(*self.ds._group_tasks, return_exceptions=True)

    @patch(
        "hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source.configure",
        new_callable=AsyncMock,
    )
    async def test_public_connection_rate_limit_shared_across_groups(self, mock_configure):
        mock_ws = AsyncMock()
        mock_ws.connect = AsyncMock()
        mock_ws.send = AsyncMock()
        mock_ws.disconnect = AsyncMock()

        async def empty_messages():
            if False:
                yield None

        mock_ws.iter_messages = empty_messages
        self.api_factory.get_ws_assistant = AsyncMock(return_value=mock_ws)

        async def fast_sleep(delay):
            await asyncio.sleep(0.01)

        self.ds._sleep = fast_sleep

        listen_task = asyncio.create_task(self.ds.listen_for_subscriptions())

        for _ in range(50):
            if mock_ws.connect.await_count >= 2:
                break
            await asyncio.sleep(0.01)

        self.assertGreaterEqual(mock_ws.connect.await_count, 2)
        self.assertEqual(len(self.ds._group_tasks), 2)

        listen_task.cancel()
        await asyncio.gather(listen_task, return_exceptions=True)
        self.assertTrue(self.ds._stopped)

    @patch(
        "hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source.configure",
        new_callable=AsyncMock,
    )
    async def test_failed_connection_attempts_are_throttled(self, mock_configure):
        connect_attempts = 0
        mock_ws = AsyncMock()

        async def fail_connect(*args, **kwargs):
            nonlocal connect_attempts
            connect_attempts += 1
            raise ConnectionError("Public connect failed")

        mock_ws.connect = fail_connect
        mock_ws.disconnect = AsyncMock()
        self.api_factory.get_ws_assistant = AsyncMock(return_value=mock_ws)

        async def fast_sleep(delay):
            await asyncio.sleep(0.01)

        self.ds._sleep = fast_sleep

        listen_task = asyncio.create_task(self.ds.listen_for_subscriptions())

        for _ in range(50):
            if connect_attempts >= 4:
                break
            await asyncio.sleep(0.01)

        self.assertGreaterEqual(connect_attempts, 4)

        listen_task.cancel()
        await asyncio.gather(listen_task, return_exceptions=True)
        self.assertTrue(self.ds._stopped)

    async def test_is_ready_false_while_waiting_for_connection(self):
        self.assertFalse(self.ds.is_ready())
        self.assertEqual(len(self.ds._validated), 0)

    async def test_is_ready_false_during_failures_and_invalidation(self):
        self.assertFalse(self.ds.is_ready())
        self.ds._validated.add("PAIR0-USDT")
        # Still false because not all pairs validated and snapshots missing
        self.assertFalse(self.ds.is_ready())
        self.ds._invalidate(["PAIR0-USDT"])
        self.assertNotIn("PAIR0-USDT", self.ds._validated)
        self.assertFalse(self.ds.is_ready())

    @patch(
        "hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source.configure",
        new_callable=AsyncMock,
    )
    async def test_more_than_twenty_connections_strictly_bounded_in_rolling_window(self, mock_configure):
        simulated_time = [1000.0]
        connect_timestamps = []
        acquired_slots = []

        def mock_time():
            return simulated_time[0]

        mock_ws = AsyncMock()

        async def fail_connect(*args, **kwargs):
            connect_timestamps.append(simulated_time[0])
            raise ConnectionError("Public connect failed")

        mock_ws.connect = fail_connect
        mock_ws.disconnect = AsyncMock()
        self.api_factory.get_ws_assistant = AsyncMock(return_value=mock_ws)

        original_execute_task = self.throttler.execute_task

        def wrapped_execute_task(limit_id):
            context = original_execute_task(limit_id)
            original_acquire = context.acquire

            async def tracking_acquire():
                await original_acquire()
                acquired_slots.append(simulated_time[0])

            context.acquire = tracking_acquire
            return context

        self.throttler.execute_task = wrapped_execute_task

        async def fast_sleep(delay):
            await asyncio.sleep(0.001)

        self.ds._sleep = fast_sleep

        with patch("time.time", side_effect=mock_time):
            listen_task = asyncio.create_task(self.ds.listen_for_subscriptions())

            # Wait until all 20 tokens are consumed at simulated_time = 1000.0
            for _ in range(100):
                if len(acquired_slots) >= 20 and len(connect_timestamps) >= 20:
                    break
                await asyncio.sleep(0.005)

            self.assertEqual(len(connect_timestamps), 20)
            self.assertEqual(len(acquired_slots), 20)

            # Advance time to 1059.99 (still within 60s window from 1000.0)
            simulated_time[0] = 1059.99
            # Allow throttler polling loops to run and verify attempt 21 remains blocked
            await asyncio.sleep(0.05)
            self.assertEqual(len(connect_timestamps), 20)
            self.assertEqual(len(acquired_slots), 20)

            # Now advance time past 60s window to 1060.01
            simulated_time[0] = 1060.01
            # Wait for throttler to release capacity and allow 21st connection
            for _ in range(100):
                if len(connect_timestamps) > 20:
                    break
                await asyncio.sleep(0.005)

            self.assertGreaterEqual(len(connect_timestamps), 21)
            self.assertGreaterEqual(len(acquired_slots), 21)
            self.assertEqual(connect_timestamps[20], 1060.01)
            self.assertEqual(acquired_slots[20], 1060.01)

            listen_task.cancel()
            await asyncio.gather(listen_task, return_exceptions=True)

    @patch(
        "hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source.configure",
        new_callable=AsyncMock,
    )
    async def test_mixed_success_and_failure_attempts_counted(self, mock_configure):
        attempts = []
        call_count = 0

        async def mock_connect(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count % 2 == 1:
                attempts.append(("success", call_count))
            else:
                attempts.append(("failure", call_count))
                raise ConnectionError("Connection dropped")

        mock_ws = AsyncMock()
        mock_ws.connect = mock_connect
        mock_ws.disconnect = AsyncMock()

        async def empty_messages():
            await asyncio.sleep(0.01)
            if False:
                yield None

        mock_ws.iter_messages = empty_messages
        self.api_factory.get_ws_assistant = AsyncMock(return_value=mock_ws)

        async def fast_sleep(delay):
            await asyncio.sleep(0.005)

        self.ds._sleep = fast_sleep

        listen_task = asyncio.create_task(self.ds.listen_for_subscriptions())

        for _ in range(100):
            if len(attempts) >= 6:
                break
            await asyncio.sleep(0.01)

        listen_task.cancel()
        await asyncio.gather(listen_task, return_exceptions=True)

        successes = [a for a in attempts if a[0] == "success"]
        failures = [a for a in attempts if a[0] == "failure"]
        self.assertGreaterEqual(len(successes), 2)
        self.assertGreaterEqual(len(failures), 2)
        # All attempts (both successful and failed) must be counted in throttler task_logs
        public_logs = [
            log for log in self.throttler._task_logs if log.rate_limit.limit_id == C.WS_PUBLIC_CONNECTION_LIMIT_ID
        ]
        self.assertGreaterEqual(len(public_logs), len(attempts))

    @patch(
        "hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source.configure",
        new_callable=AsyncMock,
    )
    async def test_factory_called_before_throttler_reservation(self, mock_configure):
        call_sequence = []
        mock_ws = AsyncMock()

        async def mock_connect(*args, **kwargs):
            call_sequence.append("connect")

        mock_ws.connect = mock_connect
        mock_ws.disconnect = AsyncMock()

        async def empty_messages():
            if False:
                yield None

        mock_ws.iter_messages = empty_messages

        async def mock_get_ws_assistant():
            call_sequence.append("factory_start")
            await asyncio.sleep(0.02)
            call_sequence.append("factory_end")
            return mock_ws

        self.api_factory.get_ws_assistant = mock_get_ws_assistant

        original_execute_task = self.throttler.execute_task

        def wrapped_execute_task(limit_id):
            call_sequence.append(f"throttler_enter_{limit_id}")
            return original_execute_task(limit_id)

        self.throttler.execute_task = wrapped_execute_task

        self.ds._trading_pairs = ["PAIR0-USDT"]
        listen_task = asyncio.create_task(self.ds.listen_for_subscriptions())

        for _ in range(50):
            if "connect" in call_sequence:
                break
            await asyncio.sleep(0.01)

        listen_task.cancel()
        await asyncio.gather(listen_task, return_exceptions=True)

        self.assertIn("factory_start", call_sequence)
        self.assertIn("factory_end", call_sequence)
        self.assertIn(f"throttler_enter_{C.WS_PUBLIC_CONNECTION_LIMIT_ID}", call_sequence)
        self.assertIn("connect", call_sequence)

        factory_end_idx = call_sequence.index("factory_end")
        throttler_enter_idx = call_sequence.index(f"throttler_enter_{C.WS_PUBLIC_CONNECTION_LIMIT_ID}")
        connect_idx = call_sequence.index("connect")

        # Factory completes before the throttler slot is reserved
        self.assertLess(factory_end_idx, throttler_enter_idx)
        self.assertLess(throttler_enter_idx, connect_idx)

    @patch(
        "hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source.configure",
        new_callable=AsyncMock,
    )
    async def test_stop_while_blocked_in_throttler_cleans_up_without_leaks(self, mock_configure):
        # Exhaust rate limit capacity so subsequent attempts are blocked
        for _ in range(C.WS_PUBLIC_CONNECTION_RATE_LIMIT):
            async with self.throttler.execute_task(limit_id=C.WS_PUBLIC_CONNECTION_LIMIT_ID):
                pass

        mock_ws = AsyncMock()
        mock_ws.connect = AsyncMock()
        mock_ws.disconnect = AsyncMock()
        self.api_factory.get_ws_assistant = AsyncMock(return_value=mock_ws)

        listen_task = asyncio.create_task(self.ds.listen_for_subscriptions())
        await asyncio.sleep(0.05)

        # Both groups should be waiting in throttler, not yet connected
        self.assertEqual(mock_ws.connect.await_count, 0)
        self.assertGreaterEqual(self.api_factory.get_ws_assistant.await_count, 1)
        self.assertEqual(len(self.ds._group_tasks), 2)
        group_tasks = list(self.ds._group_tasks)

        listen_task.cancel()
        await asyncio.gather(listen_task, return_exceptions=True)

        self.assertTrue(self.ds._stopped)
        self.assertEqual(mock_ws.connect.await_count, 0)
        self.assertGreaterEqual(mock_ws.disconnect.await_count, 1)
        self.assertEqual(len(self.ds._group_tasks), 0)
        for task in group_tasks:
            self.assertTrue(task.cancelled() or task.done())

    @patch(
        "hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_order_book_data_source.configure",
        new_callable=AsyncMock,
    )
    async def test_stop_cancels_all_group_tasks_without_leaks(self, mock_configure):
        mock_ws = AsyncMock()
        mock_ws.connect = AsyncMock()
        mock_ws.disconnect = AsyncMock()

        async def hanging_messages():
            while True:
                await asyncio.sleep(10)
                yield None

        mock_ws.iter_messages = hanging_messages
        self.api_factory.get_ws_assistant = AsyncMock(return_value=mock_ws)

        listen_task = asyncio.create_task(self.ds.listen_for_subscriptions())
        await asyncio.sleep(0.05)

        self.assertEqual(len(self.ds._group_tasks), 2)
        group_tasks = list(self.ds._group_tasks)

        listen_task.cancel()
        await asyncio.gather(listen_task, return_exceptions=True)

        self.assertTrue(self.ds._stopped)
        self.assertEqual(len(self.ds._group_tasks), 0)
        self.assertGreaterEqual(mock_ws.disconnect.await_count, 2)
        for task in group_tasks:
            self.assertTrue(task.cancelled() or task.done())
