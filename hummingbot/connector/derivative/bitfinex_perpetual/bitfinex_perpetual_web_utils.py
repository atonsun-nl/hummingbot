from hummingbot.connector.derivative.bitfinex_perpetual import (
    bitfinex_perpetual_constants as CONSTANTS,
)
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory


def public_rest_url(path_url, domain=CONSTANTS.DEFAULT_DOMAIN):
    return CONSTANTS.PUBLIC_REST_URL + path_url


def private_rest_url(path_url, domain=CONSTANTS.DEFAULT_DOMAIN):
    return CONSTANTS.PRIVATE_REST_URL + path_url


def build_api_factory(throttler=None, auth=None):
    return WebAssistantsFactory(throttler=throttler or AsyncThrottler(CONSTANTS.RATE_LIMITS), auth=auth)
