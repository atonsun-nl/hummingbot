import asyncio

from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest


class SequenceTracker:
    def __init__(self):
        self.last = None

    def check(self, message):
        if not isinstance(message[-1], int) or isinstance(message[-1], bool) or len(message) < 3:
            raise ConnectionError("Missing Bitfinex stream sequence")
        sequence = message[-1]
        if self.last is not None and sequence != self.last + 1:
            raise ConnectionError(f"Bitfinex sequence gap: expected {self.last + 1}, got {sequence}")
        self.last = sequence


def check_control(message):
    if message.get("event") == "error":
        raise ConnectionError(f"Bitfinex websocket error code {message.get('code')}")
    if message.get("event") == "info":
        if message.get("code") in (20051, 20060, 20061) or message.get("platform", {}).get("status") == 0:
            raise ConnectionError(f"Bitfinex stream restart/maintenance {message.get('code')}")
        if "version" in message and message["version"] != 2:
            raise ConnectionError("Unsupported Bitfinex websocket version")


async def configure(ws, flags):
    await ws.send(WSJSONRequest(payload={"event": "conf", "flags": flags}))

    async def wait():
        while True:
            response = await ws.receive()
            if response is None:
                raise ConnectionError("Stream closed before configuration acknowledgement")
            data = response.data
            if isinstance(data, dict):
                check_control(data)
                if data.get("event") == "conf":
                    if data.get("status") != "OK":
                        raise ConnectionError("Bitfinex rejected stream configuration")
                    return

    await asyncio.wait_for(wait(), timeout=20)
