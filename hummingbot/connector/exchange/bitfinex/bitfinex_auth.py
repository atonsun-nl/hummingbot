import hashlib
import hmac
import json
import time
from urllib.parse import urlparse

from hummingbot.core.web_assistant.auth import AuthBase


class BitfinexAuth(AuthBase):
    def __init__(self, api_key, secret_key, nonce_provider=None):
        self.api_key = api_key
        self._secret = secret_key
        self._nonce_provider = nonce_provider or (lambda: time.time_ns() // 1000)
        self._last_nonce = 0

    def nonce(self):
        self._last_nonce = max(int(self._nonce_provider()), self._last_nonce + 1)
        return str(self._last_nonce)

    def sign(self, payload):
        return hmac.new(self._secret.encode(), payload.encode(), hashlib.sha384).hexdigest()

    async def rest_authenticate(self, request):
        if request.data is None:
            request.data = "{}"
        elif not isinstance(request.data, str):
            request.data = json.dumps(request.data)
        nonce = self.nonce()
        request.headers = {
            **(request.headers or {}),
            "Content-Type": "application/json",
            "bfx-apikey": self.api_key,
            "bfx-nonce": nonce,
            "bfx-signature": self.sign(f"/api{urlparse(request.url).path}{nonce}{request.data}"),
        }
        return request

    def websocket_payload(self):
        nonce = self.nonce()
        payload = "AUTH" + nonce
        return {
            "event": "auth",
            "apiKey": self.api_key,
            "authNonce": nonce,
            "authPayload": payload,
            "authSig": self.sign(payload),
            "filter": ["trading", "wallet"],
        }

    async def ws_authenticate(self, request):
        request.payload = self.websocket_payload()
        return request
