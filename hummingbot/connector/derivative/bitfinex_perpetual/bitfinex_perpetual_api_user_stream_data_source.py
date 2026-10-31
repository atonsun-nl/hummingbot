import asyncio
from typing import Dict, Optional, Set

from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_constants as C,
)
from hummingbot.connector.exchange.bitfinex.bitfinex_stream_utils import (
    SequenceTracker,
    check_control,
    configure,
)
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.api_throttler.data_types import RateLimit
from hummingbot.core.data_type.user_stream_tracker_data_source import (
    UserStreamTrackerDataSource,
)
from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest


class BitfinexPerpetualAPIUserStreamDataSource(UserStreamTrackerDataSource):
    def __init__(self, auth, connector, api_factory, calc_throttler: Optional[AsyncThrottler] = None):
        super().__init__()
        self._auth = auth
        self._connector = connector
        self._api_factory = api_factory
        self.authenticated = False
        self.epoch = 0
        self._ws_assistant = None
        self._calc_throttler = calc_throttler or AsyncThrottler(
            rate_limits=[
                RateLimit(
                    limit_id=C.WS_CALC_LIMIT_ID,
                    limit=C.WS_CALC_RATE_LIMIT,
                    time_interval=C.WS_CALC_RATE_INTERVAL,
                )
            ],
            safety_margin_pct=0.0,
            retry_interval=0.05,
        )
        self._calc_pending: Set[str] = set()
        self._calc_in_flight: Set[str] = set()
        self._calc_exhausted: Set[str] = set()
        self._calc_attempts: Dict[str, int] = {}
        self._calc_event = asyncio.Event()
        self._calc_task: Optional[asyncio.Task] = None
        self._calc_retry_tasks: Set[asyncio.Task] = set()
        self._calc_retry_by_currency: Dict[str, asyncio.Task] = {}
        self._calc_generation: Dict[str, object] = {}

    async def listen_for_user_stream(self, output):
        while True:
            self.epoch += 1
            epoch = self.epoch
            self.authenticated = False
            self._connector._invalidate_available_balances(epoch)
            self._connector._private_ready = False
            self._connector._user_snapshots.clear()
            stopping = False
            try:
                await asyncio.gather(*self._cancel_calc_tasks(preserve_pending=True), return_exceptions=True)
                self._ws_assistant = await self._api_factory.get_ws_assistant()
                ws = self._ws_assistant
                await ws.connect(ws_url=C.PRIVATE_WS_URL, ping_timeout=20, message_timeout=C.STREAM_TIMEOUT)
                await configure(ws, 65536)
                # Hold the same lock as REST through the auth acknowledgement: nonce arrival order matters.
                async with self._connector._private_request_lock:
                    await ws.send(WSJSONRequest(payload=self._auth.websocket_payload()))
                    await asyncio.wait_for(self._wait_for_auth(ws), timeout=20)
                self.authenticated = True
                if self._calc_pending:
                    self._calc_event.set()
                self._calc_task = asyncio.create_task(self._calc_worker(epoch, ws))
                output.put_nowait({"epoch": epoch, "data": {"event": "bitfinex_authenticated"}})
                sequence = SequenceTracker()
                async for response in ws.iter_messages():
                    data = response.data
                    if isinstance(data, dict):
                        check_control(data)
                    elif isinstance(data, list):
                        sequence.check(data)
                        if data[0] != 0:
                            raise ConnectionError("Unexpected Bitfinex private channel")
                        if data[1] != "hb":
                            output.put_nowait({"epoch": epoch, "data": data})
                raise ConnectionError("Bitfinex user stream ended")
            except asyncio.CancelledError:
                stopping = True
                raise
            except Exception as error:
                self.logger().warning(f"Bitfinex user stream restarting: {error}")
            finally:
                self.authenticated = False
                self._connector._private_ready = False
                await asyncio.gather(*self._cancel_calc_tasks(preserve_pending=not stopping), return_exceptions=True)
                if self._ws_assistant is not None:
                    try:
                        await self._ws_assistant.disconnect()
                    except asyncio.CancelledError:
                        self._cancel_calc_tasks()
                        raise
                    except Exception as error:
                        self.logger().warning(f"Error disconnecting private websocket assistant: {error}")
                self._ws_assistant = None
            try:
                await self._sleep(5)
            except asyncio.CancelledError:
                await asyncio.gather(*self._cancel_calc_tasks(), return_exceptions=True)
                raise

    def request_wallet_calculation(self, currency: str) -> None:
        if currency in self._calc_in_flight or currency in self._calc_exhausted:
            return
        self._calc_in_flight.add(currency)
        self._calc_attempts[currency] = 0
        self._calc_generation[currency] = object()
        self._calc_pending.add(currency)
        if self.authenticated and self._ws_assistant is not None:
            self._calc_event.set()

    def notify_wallet_known(self, currency: str) -> None:
        self._calc_in_flight.discard(currency)
        self._calc_exhausted.discard(currency)
        self._calc_attempts.pop(currency, None)
        self._calc_pending.discard(currency)
        self._calc_generation.pop(currency, None)
        retry = self._calc_retry_by_currency.pop(currency, None)
        if retry is not None:
            retry.cancel()

    def _cancel_calc_tasks(self, preserve_pending=False):
        currencies = self._calc_in_flight | self._calc_pending | self._calc_exhausted if preserve_pending else set()
        tasks = set(self._calc_retry_tasks)
        if self._calc_task is not None:
            tasks.add(self._calc_task)
            self._calc_task = None
        for task in tasks:
            task.cancel()
        self._calc_retry_tasks.clear()
        self._calc_retry_by_currency.clear()
        self._calc_generation.clear()
        self._calc_pending.clear()
        self._calc_in_flight.clear()
        self._calc_exhausted.clear()
        self._calc_attempts.clear()
        self._calc_event.clear()
        for currency in currencies:
            self.request_wallet_calculation(currency)
        return tasks

    async def _calc_worker(self, epoch: int, ws):
        try:
            while self.authenticated and epoch == self.epoch and ws is self._ws_assistant:
                await self._calc_event.wait()
                self._calc_event.clear()
                if not (self.authenticated and epoch == self.epoch and ws is self._ws_assistant):
                    break
                while self._calc_pending and self.authenticated and epoch == self.epoch and ws is self._ws_assistant:
                    curr = next(iter(self._calc_pending))
                    generation = self._calc_generation[curr]
                    # One element per frame keeps the native limiter's accounting
                    # at the actual send, without accumulating slots before a batch.
                    async with self._calc_throttler.execute_task(C.WS_CALC_LIMIT_ID):
                        if not (self.authenticated and epoch == self.epoch and ws is self._ws_assistant):
                            return
                        if self._calc_generation.get(curr) is not generation:
                            continue
                        self._calc_pending.discard(curr)
                        attempts = self._calc_attempts[curr] + 1
                        self._calc_attempts[curr] = attempts
                        payload = [0, "calc", None, [[f"wallet_margin_{curr}"]]]
                        try:
                            await asyncio.wait_for(ws.send(WSJSONRequest(payload=payload)), timeout=C.STREAM_TIMEOUT)
                        except Exception as error:
                            self.logger().warning(f"Error sending wallet calc for {curr}: {error}")

                    if not (self.authenticated and epoch == self.epoch and ws is self._ws_assistant):
                        return
                    if self._calc_generation.get(curr) is not generation:
                        continue
                    if attempts < C.WS_CALC_MAX_ATTEMPTS:
                        task = asyncio.create_task(self._schedule_retry(curr, epoch, attempts, generation))
                        self._calc_retry_tasks.add(task)
                        self._calc_retry_by_currency[curr] = task
                        task.add_done_callback(self._calc_retry_tasks.discard)
                    else:
                        self._calc_in_flight.discard(curr)
                        self._calc_exhausted.add(curr)
        except asyncio.CancelledError:
            pass
        except Exception as error:
            self.logger().warning(f"Bitfinex user stream calc worker error: {error}")

    async def _schedule_retry(self, currency: str, epoch: int, attempt: int, generation: object):
        try:
            await self._sleep(C.WS_CALC_RETRY_INTERVAL)
            if (
                self.authenticated
                and epoch == self.epoch
                and currency in self._calc_in_flight
                and currency not in self._calc_exhausted
                and self._calc_generation.get(currency) is generation
                and self._calc_attempts.get(currency) == attempt
            ):
                self._calc_pending.add(currency)
                self._calc_event.set()
        except asyncio.CancelledError:
            pass
        finally:
            if self._calc_retry_by_currency.get(currency) is asyncio.current_task():
                self._calc_retry_by_currency.pop(currency, None)

    async def _wait_for_auth(self, ws):
        while True:
            response = await ws.receive()
            if response is None:
                raise ConnectionError("Bitfinex closed before authentication")
            data = response.data
            if isinstance(data, dict):
                check_control(data)
                if data.get("event") == "auth":
                    if data.get("status") != "OK":
                        raise ConnectionError("Bitfinex authentication rejected; check API permissions")
                    return
