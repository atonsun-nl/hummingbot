import asyncio

from hummingbot.connector.exchange.bitfinex import bitfinex_constants as C
from hummingbot.connector.exchange.bitfinex.bitfinex_stream_utils import (
    SequenceTracker,
    check_control,
    configure,
)
from hummingbot.core.data_type.user_stream_tracker_data_source import (
    UserStreamTrackerDataSource,
)
from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest


class BitfinexAPIUserStreamDataSource(UserStreamTrackerDataSource):
    def __init__(self, auth, connector, api_factory):
        super().__init__()
        self._auth = auth
        self._connector = connector
        self._api_factory = api_factory
        self.authenticated = False
        self.epoch = 0

    async def listen_for_user_stream(self, output):
        while True:
            self.epoch += 1
            epoch = self.epoch
            self.authenticated = False
            self._connector._private_ready = False
            try:
                self._ws_assistant = await self._api_factory.get_ws_assistant()
                ws = self._ws_assistant
                await ws.connect(ws_url=C.PRIVATE_WS_URL, ping_timeout=20, message_timeout=C.STREAM_TIMEOUT)
                await configure(ws, 65536)
                # Hold the same lock as REST through the auth acknowledgement: nonce arrival order matters.
                async with self._connector._private_request_lock:
                    await ws.send(WSJSONRequest(payload=self._auth.websocket_payload()))
                    await asyncio.wait_for(self._wait_for_auth(ws), timeout=20)
                self.authenticated = True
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
                raise ConnectionError("Bitfinex private stream ended")
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.logger().warning(f"Bitfinex user stream restarting: {error}")
            finally:
                self.authenticated = False
                self._connector._private_ready = False
                if self._ws_assistant is not None:
                    await self._ws_assistant.disconnect()
                self._ws_assistant = None
            await self._sleep(5)

    async def request_wallet_calculation(self, currency):
        if self.authenticated and self._ws_assistant is not None:
            await self._ws_assistant.send(WSJSONRequest(payload=[0, "calc", None, [[f"wallet_exchange_{currency}"]]]))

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
