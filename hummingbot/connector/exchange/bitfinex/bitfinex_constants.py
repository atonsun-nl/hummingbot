from hummingbot.core.api_throttler.data_types import LinkedLimitWeightPair, RateLimit

DEFAULT_DOMAIN = "main"
PUBLIC_REST_URL = "https://api-pub.bitfinex.com"
PRIVATE_REST_URL = "https://api.bitfinex.com"
PUBLIC_WS_URL = "wss://api-pub.bitfinex.com/ws/2"
PRIVATE_WS_URL = "wss://api.bitfinex.com/ws/2"
STATUS = "/v2/platform/status"
PAIRS = "/v2/conf/pub:info:pair"
PAIR_LIST = "/v2/conf/pub:list:pair:exchange"
TICKER = "/v2/ticker/{symbol}"
WALLETS = "/v2/auth/r/wallets"
ORDERS = "/v2/auth/r/orders/{symbol}"
HISTORY = "/v2/auth/r/orders/{symbol}/hist"
TRADES = "/v2/auth/r/order/{symbol}:{order_id}/trades"
SUBMIT = "/v2/auth/w/order/submit"
CANCEL = "/v2/auth/w/order/cancel"
POST_ONLY = 4096
WS_FLAGS = 131072 + 65536
BOOK_DEPTH = 100
PAIRS_PER_CONNECTION = 12
STREAM_TIMEOUT = 45.0
REST_LIMIT = "bitfinex-rest"
RATE_LIMITS = [RateLimit(REST_LIMIT, 90, 60)] + [
    RateLimit(
        path,
        10 if path in (STATUS, PAIRS, PAIR_LIST, TICKER) else 90,
        60,
        linked_limits=[LinkedLimitWeightPair(REST_LIMIT)],
    )
    for path in (STATUS, PAIRS, PAIR_LIST, TICKER, WALLETS, ORDERS, HISTORY, TRADES, SUBMIT, CANCEL)
]
