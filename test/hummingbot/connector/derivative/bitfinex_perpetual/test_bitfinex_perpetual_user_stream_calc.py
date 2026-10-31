import asyncio
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_constants as C,
)
from hummingbot.connector.derivative.bitfinex_perpetual.bitfinex_perpetual_api_user_stream_data_source import (
    BitfinexPerpetualAPIUserStreamDataSource,
)
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.api_throttler.data_types import RateLimit


class BitfinexPerpetualUserStreamCalcTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.auth = MagicMock()
        self.connector = MagicMock()
        self.connector._private_request_lock = asyncio.Lock()
        self.connector._user_snapshots = set()
        self.connector._private_ready = False
        self.api_factory = MagicMock()

        self.throttler = AsyncThrottler(
            rate_limits=[
                RateLimit(
                    limit_id=C.WS_CALC_LIMIT_ID,
                    limit=C.WS_CALC_RATE_LIMIT,
                    time_interval=C.WS_CALC_RATE_INTERVAL,
                )
            ],
            safety_margin_pct=0.0,
            retry_interval=0.01,
        )

        self.ds = BitfinexPerpetualAPIUserStreamDataSource(
            auth=self.auth,
            connector=self.connector,
            api_factory=self.api_factory,
            calc_throttler=self.throttler,
        )

    async def asyncTearDown(self):
        tasks = self.ds._cancel_calc_tasks()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def test_burst_single_currency_deduplicated(self):
        mock_ws = AsyncMock()
        self.ds.authenticated = True
        self.ds.epoch = 1
        self.ds._ws_assistant = mock_ws

        worker_task = asyncio.create_task(self.ds._calc_worker(1, mock_ws))
        self.ds._calc_task = worker_task

        # Burst 100 requests for the same currency
        for _ in range(100):
            self.ds.request_wallet_calculation("USTF0")

        # Let the worker process
        await asyncio.sleep(0.05)
        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)

        # Must have sent exactly 1 calc request
        self.assertEqual(1, mock_ws.send.await_count)
        call_args = mock_ws.send.await_args[0][0]
        payload = call_args.payload
        self.assertEqual(payload, [0, "calc", None, [["wallet_margin_USTF0"]]])

    async def test_burst_multiple_currencies_batched_within_rate_limit(self):
        mock_ws = AsyncMock()
        self.ds.authenticated = True
        self.ds.epoch = 1
        self.ds._ws_assistant = mock_ws

        worker_task = asyncio.create_task(self.ds._calc_worker(1, mock_ws))
        self.ds._calc_task = worker_task

        # Request 12 different currencies
        currencies = [f"CURR_{i}" for i in range(12)]
        for c in currencies:
            self.ds.request_wallet_calculation(c)

        # Frames should carry at most WS_CALC_RATE_LIMIT elements
        await asyncio.sleep(0.05)
        self.assertGreaterEqual(mock_ws.send.await_count, 1)

        first_payload = mock_ws.send.await_args_list[0][0][0].payload
        first_batch = first_payload[3]
        self.assertLessEqual(len(first_batch), C.WS_CALC_RATE_LIMIT)

        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)

    async def test_rolling_rate_limit_strictly_enforced_mixed_bursts(self):
        simulated_time = [1000.0]
        send_timestamps = []
        payloads = []

        def mock_time():
            return simulated_time[0]

        mock_ws = AsyncMock()

        async def track_send(request):
            payloads.append(request.payload)
            send_timestamps.extend([simulated_time[0]] * len(request.payload[3]))

        async def wait_for_elements(count):
            async with asyncio.timeout(2):
                while len(send_timestamps) < count:
                    await asyncio.sleep(0.001)

        mock_ws.send = track_send
        self.ds.authenticated = True
        self.ds.epoch = 1
        self.ds._ws_assistant = mock_ws

        with patch("time.time", side_effect=mock_time):
            worker_task = asyncio.create_task(self.ds._calc_worker(1, mock_ws))
            self.ds._calc_task = worker_task

            try:
                for c in ("C1", "C2", "C3"):
                    self.ds.request_wallet_calculation(c)
                await wait_for_elements(3)

                simulated_time[0] = 1000.1
                for i in range(8):
                    self.ds.request_wallet_calculation(f"B2_{i}")
                # Allow the old batch worker to reserve slots before the first slots expire.
                await asyncio.sleep(0.05)
                simulated_time[0] = 1001.11
                await wait_for_elements(11)

                for i in range(5):
                    self.ds.request_wallet_calculation(f"B3_{i}")
                await wait_for_elements(16)

                self.assertEqual(16, len(send_timestamps))
                self.assertTrue(all(len(payload[3]) <= C.WS_CALC_MAX_BATCH for payload in payloads))
                currencies = [entry[0] for payload in payloads for entry in payload[3]]
                self.assertEqual(16, len(set(currencies)))
                peak = max(
                    sum(end - C.WS_CALC_RATE_INTERVAL < ts <= end for ts in send_timestamps) for end in send_timestamps
                )
                self.assertLessEqual(peak, C.WS_CALC_RATE_LIMIT)
            finally:
                worker_task.cancel()
                await asyncio.gather(worker_task, return_exceptions=True)

    async def test_wallet_known_during_throttle_wait_drops_currency(self):
        simulated_time = [1000.0]

        def mock_time():
            return simulated_time[0]

        mock_ws = AsyncMock()
        sent_currencies = []

        async def track_send(request):
            payload = request.payload
            sent_currencies.append(payload[3][0][0].replace("wallet_margin_", ""))

        mock_ws.send = track_send
        self.ds.authenticated = True
        self.ds.epoch = 1
        self.ds._ws_assistant = mock_ws

        with patch("time.time", side_effect=mock_time):
            # Exhaust capacity with 8 dummy requests
            for _ in range(8):
                async with self.throttler.execute_task(C.WS_CALC_LIMIT_ID):
                    pass

            worker_task = asyncio.create_task(self.ds._calc_worker(1, mock_ws))
            self.ds._calc_task = worker_task

            # Request calculation for "DROPPED_CURR"
            self.ds.request_wallet_calculation("DROPPED_CURR")
            await asyncio.sleep(0.02)

            # Worker is blocked waiting for throttler slot
            self.assertEqual(len(sent_currencies), 0)

            # Mark "DROPPED_CURR" as known before throttler capacity is freed
            self.ds.notify_wallet_known("DROPPED_CURR")

            # Advance time by 1.1s so throttler capacity frees up
            simulated_time[0] = 1001.1
            await asyncio.sleep(0.05)

            # Worker must drop "DROPPED_CURR" and NOT send anything
            self.assertEqual(len(sent_currencies), 0)
            self.assertNotIn("DROPPED_CURR", self.ds._calc_pending)

            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)

    async def test_retry_when_not_confirmed_and_exhaustion(self):
        mock_ws = AsyncMock()
        self.ds.authenticated = True
        self.ds.epoch = 1
        self.ds._ws_assistant = mock_ws

        sleep_calls = []

        async def fast_sleep(delay):
            sleep_calls.append(delay)
            await asyncio.sleep(0.01)

        self.ds._sleep = fast_sleep

        worker_task = asyncio.create_task(self.ds._calc_worker(1, mock_ws))
        self.ds._calc_task = worker_task

        self.ds.request_wallet_calculation("USTF0")

        # Wait for retries up to max attempts (3)
        for _ in range(15):
            if "USTF0" in self.ds._calc_exhausted:
                break
            await asyncio.sleep(0.03)

        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)

        self.assertEqual(C.WS_CALC_MAX_ATTEMPTS, mock_ws.send.await_count)
        self.assertIn("USTF0", self.ds._calc_exhausted)
        self.assertNotIn("USTF0", self.ds._calc_in_flight)

    async def test_notify_wallet_known_cancels_retry(self):
        mock_ws = AsyncMock()
        self.ds.authenticated = True
        self.ds.epoch = 1
        self.ds._ws_assistant = mock_ws

        async def slow_sleep(delay):
            await asyncio.sleep(0.5)

        self.ds._sleep = slow_sleep

        worker_task = asyncio.create_task(self.ds._calc_worker(1, mock_ws))
        self.ds._calc_task = worker_task

        self.ds.request_wallet_calculation("USTF0")
        await asyncio.sleep(0.05)

        # 1st attempt sent
        self.assertEqual(1, mock_ws.send.await_count)
        self.assertIn("USTF0", self.ds._calc_in_flight)

        # Notify known
        self.ds.notify_wallet_known("USTF0")
        self.assertNotIn("USTF0", self.ds._calc_in_flight)

        # Even if retry triggers, nothing should be sent
        await asyncio.sleep(0.05)
        self.assertEqual(1, mock_ws.send.await_count)

        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)

    async def test_old_retry_cancelled_on_notify_and_does_not_fire_in_new_unknown_cycle(self):
        mock_ws = AsyncMock()
        self.ds.authenticated = True
        self.ds.epoch = 1
        self.ds._ws_assistant = mock_ws

        fast_sleep_event = asyncio.Event()

        async def custom_sleep(delay):
            await fast_sleep_event.wait()

        self.ds._sleep = custom_sleep

        worker_task = asyncio.create_task(self.ds._calc_worker(1, mock_ws))
        self.ds._calc_task = worker_task

        # Request currency "USTF0"
        self.ds.request_wallet_calculation("USTF0")
        await asyncio.sleep(0.02)

        # 1st attempt sent
        self.assertEqual(mock_ws.send.await_count, 1)
        self.assertIn("USTF0", self.ds._calc_retry_by_currency)
        old_retry = self.ds._calc_retry_by_currency["USTF0"]

        # Notify known cancels the retry task
        self.ds.notify_wallet_known("USTF0")
        await asyncio.sleep(0)
        self.assertTrue(old_retry.cancelled() or old_retry.done())
        self.assertNotIn("USTF0", self.ds._calc_retry_by_currency)

        # Release sleep
        fast_sleep_event.set()
        await asyncio.sleep(0.02)
        self.assertEqual(mock_ws.send.await_count, 1)

        # Later, a new unknown cycle for "USTF0" begins
        fast_sleep_event.clear()
        self.ds.request_wallet_calculation("USTF0")
        await asyncio.sleep(0.02)

        # 2nd send occurred (new cycle attempt 1)
        self.assertEqual(mock_ws.send.await_count, 2)
        self.assertEqual(self.ds._calc_attempts["USTF0"], 1)
        new_retry = self.ds._calc_retry_by_currency["USTF0"]
        self.assertIsNot(old_retry, new_retry)

        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)

    async def test_listen_for_user_stream_lifecycle_reconnect_and_stop_regression(self):
        # 1. Preauth request before starting listen_for_user_stream
        self.ds.request_wallet_calculation("USTF0")
        self.assertIn("USTF0", self.ds._calc_pending)

        # Mock WS 1
        ws1 = AsyncMock()
        ws1_sent_payloads = []

        async def ws1_send(request):
            ws1_sent_payloads.append(request.payload)

        ws1.send = AsyncMock(side_effect=ws1_send)
        ws1.connect = AsyncMock()
        ws1.disconnect = AsyncMock()

        conf_response = MagicMock(data={"event": "conf", "status": "OK"})
        auth_response = MagicMock(data={"event": "auth", "status": "OK"})
        ws1.receive = AsyncMock(side_effect=[conf_response, auth_response])

        stream1_fail_event = asyncio.Event()
        old_tasks = []

        async def ws1_iter_messages():
            for _ in range(50):
                if any(isinstance(p, list) and len(p) > 1 and p[1] == "calc" for p in ws1_sent_payloads):
                    break
                await asyncio.sleep(0.01)
            old_tasks.extend([self.ds._calc_task, *self.ds._calc_retry_tasks])
            stream1_fail_event.set()
            raise ConnectionError("Simulated ws1 connection drop")
            if False:
                yield None

        ws1.iter_messages = ws1_iter_messages

        # Mock WS 2
        ws2 = AsyncMock()
        ws2_sent_payloads = []

        async def ws2_send(request):
            ws2_sent_payloads.append(request.payload)

        ws2.send = AsyncMock(side_effect=ws2_send)
        ws2.connect = AsyncMock()
        ws2.disconnect = AsyncMock()
        ws2.receive = AsyncMock(side_effect=[conf_response, auth_response])

        ws2_hanging_event = asyncio.Event()

        async def ws2_iter_messages():
            await ws2_hanging_event.wait()
            if False:
                yield None

        ws2.iter_messages = ws2_iter_messages

        self.api_factory.get_ws_assistant = AsyncMock(side_effect=[ws1, ws2])

        # Controlled sleep during reconnect backoff
        sleep_called_event = asyncio.Event()
        sleep_release_event = asyncio.Event()
        retry_wait = asyncio.Event()

        async def controlled_sleep(delay):
            if not self.ds.authenticated:
                sleep_called_event.set()
                await sleep_release_event.wait()
            else:
                await retry_wait.wait()

        self.ds._sleep = controlled_sleep

        output_queue = asyncio.Queue()
        listener_task = asyncio.create_task(self.ds.listen_for_user_stream(output_queue))

        async def stop_listener():
            listener_task.cancel()
            await asyncio.gather(listener_task, return_exceptions=True)

        self.addAsyncCleanup(stop_listener)

        # Wait for ws1 stream failure and backoff sleep
        await asyncio.wait_for(stream1_fail_event.wait(), timeout=2.0)
        await asyncio.wait_for(sleep_called_event.wait(), timeout=2.0)

        # Check ws1 disconnected and listener in backoff
        self.assertFalse(self.ds.authenticated)
        ws1.disconnect.assert_awaited()
        self.assertTrue(all(task.done() for task in old_tasks))
        ws1_calc_sends = [p for p in ws1_sent_payloads if isinstance(p, list) and len(p) > 1 and p[1] == "calc"]
        self.assertEqual(len(ws1_calc_sends), 1)
        self.assertEqual(ws1_calc_sends[0], [0, "calc", None, [["wallet_margin_USTF0"]]])

        # During backoff, preauth currency is preserved for new epoch
        self.assertIn("USTF0", self.ds._calc_pending)

        # Release sleep to allow reconnect with ws2
        sleep_release_event.set()

        # Wait until ws2 authenticates and receives calc request
        for _ in range(50):
            if any(isinstance(p, list) and len(p) > 1 and p[1] == "calc" for p in ws2_sent_payloads):
                break
            await asyncio.sleep(0.01)

        ws2_calc_sends = [p for p in ws2_sent_payloads if isinstance(p, list) and len(p) > 1 and p[1] == "calc"]
        self.assertEqual(len(ws2_calc_sends), 1)
        self.assertEqual(ws2_calc_sends[0], [0, "calc", None, [["wallet_margin_USTF0"]]])

        # Verify no late send occurred on old ws1
        ws1_calc_sends_after = [p for p in ws1_sent_payloads if isinstance(p, list) and len(p) > 1 and p[1] == "calc"]
        self.assertEqual(len(ws1_calc_sends_after), 1)

        # Stop listener and verify full cleanup
        new_tasks = [self.ds._calc_task, *self.ds._calc_retry_tasks]
        await stop_listener()
        self.assertTrue(all(task.done() for task in new_tasks))

        self.assertTrue(self.ds._calc_task is None or self.ds._calc_task.done())
        self.assertEqual(len(self.ds._calc_retry_tasks), 0)
        self.assertEqual(len(self.ds._calc_retry_by_currency), 0)
        self.assertEqual(len(self.ds._calc_pending), 0)
        self.assertEqual(len(self.ds._calc_in_flight), 0)
        ws2.disconnect.assert_awaited()

    async def test_request_before_auth_queued_until_auth(self):
        mock_ws = AsyncMock()
        self.ds.authenticated = False
        self.ds._ws_assistant = None

        # Request while offline
        self.ds.request_wallet_calculation("USTF0")
        self.assertIn("USTF0", self.ds._calc_pending)

        # Now authenticate
        self.ds.authenticated = True
        self.ds.epoch = 1
        self.ds._ws_assistant = mock_ws
        if self.ds._calc_pending:
            self.ds._calc_event.set()
        worker_task = asyncio.create_task(self.ds._calc_worker(1, mock_ws))
        self.ds._calc_task = worker_task

        await asyncio.sleep(0.05)
        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)

        self.assertEqual(1, mock_ws.send.await_count)
        self.assertEqual(mock_ws.send.await_args[0][0].payload, [0, "calc", None, [["wallet_margin_USTF0"]]])

    async def test_cancel_calc_tasks_cleans_state_and_cancels_pending(self):
        self.ds._calc_pending.add("USTF0")
        self.ds._calc_in_flight.add("USTF0")
        self.ds._calc_exhausted.add("ETHF0")
        self.ds._calc_attempts["USTF0"] = 2
        self.ds._calc_generation["USTF0"] = object()

        dummy_task = asyncio.create_task(asyncio.sleep(10))
        self.ds._calc_task = dummy_task
        dummy_retry = asyncio.create_task(asyncio.sleep(10))
        self.ds._calc_retry_tasks.add(dummy_retry)
        self.ds._calc_retry_by_currency["USTF0"] = dummy_retry

        tasks = self.ds._cancel_calc_tasks()
        await asyncio.gather(*tasks, return_exceptions=True)

        self.assertTrue(dummy_task.cancelled() or dummy_task.done())
        self.assertTrue(dummy_retry.cancelled() or dummy_retry.done())
        self.assertEqual(len(self.ds._calc_pending), 0)
        self.assertEqual(len(self.ds._calc_in_flight), 0)
        self.assertEqual(len(self.ds._calc_exhausted), 0)
        self.assertEqual(len(self.ds._calc_attempts), 0)
        self.assertEqual(len(self.ds._calc_retry_tasks), 0)
        self.assertEqual(len(self.ds._calc_retry_by_currency), 0)
        self.assertEqual(len(self.ds._calc_generation), 0)
        self.assertIsNone(self.ds._calc_task)
