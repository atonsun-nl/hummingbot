from hummingbot.core.api_throttler.data_types import LinkedLimitWeightPair, RateLimit

DEFAULT_DOMAIN = "main"
EXCHANGE_NAME = "bitfinex_perpetual"
PUBLIC_REST_URL = "https://api-pub.bitfinex.com"
PRIVATE_REST_URL = "https://api.bitfinex.com"
PUBLIC_WS_URL = "wss://api-pub.bitfinex.com/ws/2"
PRIVATE_WS_URL = "wss://api.bitfinex.com/ws/2"

STATUS = "/v2/platform/status"
FUTURES_PAIRS = "/v2/conf/pub:info:pair:futures"
FUTURES_PAIR_LIST = "/v2/conf/pub:list:pair:futures"
CURRENCY_UNDL_MAP = "/v2/conf/pub:map:currency:undl"
DERIV_STATUS = "/v2/status/deriv"
DERIV_STATUS_HIST = "/v2/status/deriv/{symbol}/hist"
TICKER = "/v2/ticker/{symbol}"
WALLETS = "/v2/auth/r/wallets"
ORDERS = "/v2/auth/r/orders/{symbol}"
HISTORY = "/v2/auth/r/orders/{symbol}/hist"
TRADES = "/v2/auth/r/order/{symbol}:{order_id}/trades"
SUBMIT = "/v2/auth/w/order/submit"
CANCEL = "/v2/auth/w/order/cancel"
POSITIONS = "/v2/auth/r/positions"
LEDGERS = "/v2/auth/r/ledgers/{currency}/hist"
CALC_ORDER_AVAIL = "/v2/auth/calc/order/avail"
SET_COLLATERAL = "/v2/auth/w/deriv/pos/collateral/set"
COLLATERAL_LIMITS = "/v2/auth/calc/deriv/collateral/limits"

POST_ONLY = 4096
REDUCE_ONLY = 1024
POST_ONLY_REDUCE_ONLY = 5120
WS_FLAGS = 131072 + 65536
BOOK_DEPTH = 100
PAIRS_PER_CONNECTION = 8
STREAM_TIMEOUT = 45.0
FUNDING_RECORDING_TIMEOUT = 10.0
FUNDING_LEDGER_PAGE_SIZE = 2500
ORDER_STATE_RECORDING_TIMEOUT = 10.0

WS_CALC_LIMIT_ID = "bitfinex-perpetual-ws-calc"
WS_CALC_RATE_LIMIT = 8
WS_CALC_RATE_INTERVAL = 1.0
WS_CALC_MAX_BATCH = 30
WS_CALC_MAX_ATTEMPTS = 3
WS_CALC_RETRY_INTERVAL = 5.0

WS_PUBLIC_CONNECTION_LIMIT_ID = "bitfinex-perpetual-ws-public-connection"
WS_PUBLIC_CONNECTION_RATE_LIMIT = 20
WS_PUBLIC_CONNECTION_RATE_INTERVAL = 60.0

REST_LIMIT = "bitfinex-perpetual-rest"
RATE_LIMITS = [RateLimit(REST_LIMIT, 90, 60)] + [
    RateLimit(
        path,
        10 if path in (STATUS, FUTURES_PAIRS, FUTURES_PAIR_LIST, CURRENCY_UNDL_MAP, DERIV_STATUS, TICKER) else 90,
        60,
        linked_limits=[LinkedLimitWeightPair(REST_LIMIT)],
    )
    for path in (
        STATUS,
        FUTURES_PAIRS,
        FUTURES_PAIR_LIST,
        CURRENCY_UNDL_MAP,
        DERIV_STATUS,
        DERIV_STATUS_HIST,
        TICKER,
        WALLETS,
        ORDERS,
        HISTORY,
        TRADES,
        SUBMIT,
        CANCEL,
        POSITIONS,
        LEDGERS,
        CALC_ORDER_AVAIL,
        SET_COLLATERAL,
        COLLATERAL_LIMITS,
    )
]
