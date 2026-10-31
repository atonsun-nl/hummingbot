from hummingbot.connector.exchange.bitfinex.bitfinex_auth import BitfinexAuth


class BitfinexPerpetualAuth(BitfinexAuth):
    def __init__(self, api_key, secret_key, nonce_provider=None, submit_check=None):
        super().__init__(api_key, secret_key, nonce_provider)
        self._submit_check = submit_check

    async def rest_authenticate(self, request):
        # RESTAssistant authenticates after acquiring its throttler slot, while the
        # connector still holds the private nonce lock.
        if self._submit_check is not None:
            self._submit_check(request)
        return await super().rest_authenticate(request)

    def websocket_payload(self):
        payload = super().websocket_payload()
        payload["filter"].append("notify")
        return payload
