# Bitfinex perpetual connector

REST v2 and WebSocket v2 perpetual derivative connector for Hummingbot 2.17.0 and a standard Bitfinex API account.
The connector ID is `bitfinex_perpetual`; credentials are `bitfinex_perpetual_api_key` and `bitfinex_perpetual_secret_key`.
Use Hummingbot's `connect bitfinex_perpetual` to store them in its encrypted keystore.
The connector preserves the existing `bitfinex` spot connector and does not require FIX, FXCH, ABOS or the official SDK at runtime.

## Implemented behavior

- Linear perpetual contracts with USDt0 collateral/settlement (e.g. `tBTCF0:USTF0` <-> `BTC-USDT`, `tETHF0:USTF0` <-> `ETH-USDT`).
- Derivative `LIMIT`, `MARKET`, and post-only `LIMIT_MAKER` (4096) orders without spot `EXCHANGE` prefix.
- `PositionAction.OPEN` and `PositionAction.CLOSE` (with server-side reduce-only flag 1024; combination 5120 for LIMIT_MAKER + CLOSE).
- Explicit target leverage transmission (`lev`) on order submission.
- Position mode: `PositionMode.ONEWAY`.
- Derivatives collateral: uses Bitfinex margin wallet `USTF0` mapped to `USDT` in Hummingbot, completely isolated from spot wallet balances.
- Funding info: `index_price` is `s_decimal_NaN` (Bitfinex status payload provides spot mid rather than a composite index), `MARK_PRICE`, next funding timestamp in UTC seconds, and `CURRENT_FUNDING` as `rate`.
- Funding info stream: WebSocket `status` channel for `deriv:{symbol}`.
- Funding payment accounting: pages through `auth/r/ledgers/{currency}/hist` category 29 and accepts only a single whole instrument token (or equivalent aliases) in DESCRIPTION. BTC-USDT does not match WBTC-USDT; multiple different instruments remain unresolved. Canonical F0 symbols are resolved against the connector symbol map. This guards the text matcher and does not establish an official ledger-to-instrument contract. Payments retain venue ledger IDs, scoped to configuration, market and pair; equal timestamps remain separate records. Unknown historical rates are SQL NULL while the actual amount is retained.
- Funding history recovery: the first recording poll of each connector instance scans the available ledger history even if the recorder restored a newer payment cursor. Later polls include the oldest unresolved or uncommitted ledger timestamp. A temporary omission from a response does not retire an unresolved ID; only explicit attribution elsewhere or confirmed recording can do so. All pages must succeed before the scan state is accepted. Pages request up to the documented maximum of 2500 entries, under the existing REST limiter. Restart rediscovers unresolved entries by replay, without a new database table; persisted payment IDs prevent duplicates.
- Historical funding rate: public status history exposes `MTS`, `NEXT_FUNDING_EVT_MTS` and `CURRENT_FUNDING`, not a ledger id. The connector therefore stores no historical rate on a funding payment. A finite, zero, or negative sample, including one with the same timestamp or inside an 8h window, stays `None`. Live `FundingInfo.rate` remains `CURRENT_FUNDING` and is not replaced by `NEXT_FUNDING_ACCRUED`.
- Funding progress advances only after the recorder confirms a committed database transaction. Failed or missing recording is retried, and restarts restore only persisted IDs and cursors. Running funding polling without a recorder does not acknowledge payments.
- Protective close independence: `PositionAction.CLOSE` (reduce-only) is permitted during public order book degradation provided the private user stream is authenticated and healthy.
- Wallet balances: a null, missing, or non-finite margin available balance is unknown. The last finite value is diagnostic only and is not the budget. A new private epoch invalidates the available budget immediately, before its queued authentication event is consumed. A delayed authentication event does not invalidate an accepted balance from the same epoch again. New OPEN orders stay blocked until the current private epoch, or a REST snapshot that wins the revision check, reports a finite available balance. Sending `calc` does not restore that balance. A known zero stays known and still budgets zero. Removing a wallet snapshot entry also clears its available budget and cancels its pending calculation. Protective reduce-only CLOSE still depends only on a healthy private stream.
- Wallet calculations are deduplicated by currency within the private epoch. Each frame requests one calculation under the native limit of 8 calculations per second; slots are not accumulated before sending a batch. Missing results or send errors allow at most 3 attempts with a 5-second delay. A send is bounded by the stream timeout. Finite wallet updates cancel retries, and old calculation generations cannot restart a new unknown cycle. Reconnect carries unresolved currencies to the authenticated new socket; stop cancels and awaits the worker and retry tasks.
- Public connection attempts, including failures, share one native limit of 20 per rolling minute across all groups. Assistant creation completes before reserving the connection slot. Each group still subscribes to at most 8 pairs and 3 channels per pair; waiting for a slot does not validate its books.
- Unresolved submission resolution: CID lookup pages backwards through order history, overlapping timestamp boundaries. Missing orders or history that cannot be fully searched remain tracked and block new submissions; elapsed time alone never proves rejection.
- Pending orders, including CID, leverage and position action, are committed through the native MarketsRecorder before submission. Missing or failed persistence prevents the request; restored pending CIDs require reconciliation without resubmission.
- Submission readiness is checked again after the private nonce lock and rate-limit wait. Protective reduce-only closes retain their separate private-stream readiness requirement.
- Private `notify` subscriptions resolve explicit `on-req` rejections by CID and symbol. Confirmed terminal states take precedence over late REST acknowledgements.
- Account polling skips server-time synchronization: Bitfinex authentication uses monotonically increasing nonces rather than a server-time offset.
- P0/F0/100 order books and public trades with sequence continuity and CRC32 checksum verification.
- Snapshots `{"ws", "os", "ps"}` required for private trading readiness.
- REST/WS reconciliation with ambiguous submission tracking (preserving CID without double submission).

## Boundaries

- Inverse/BTC-settled contracts, options, Thalex, spot margin/P2P funding, and wallet transfers are excluded.
- Dynamic pair additions/removals require restarting the connector.
- The API key should be dedicated to this bot instance to avoid nonce collisions.
- Ledger category 29 has no documented instrument id. Official entry fields are ID, currency, wallet, MTS, amount, balance and free-text DESCRIPTION. The published example (`Settlement @ 185.79 on wallet margin`) does not name a pair. Matching a pair inside DESCRIPTION is unverified. Reliable ledger-to-instrument attribution is not proven. Unknown or ambiguous descriptions are logged and retained for rescan rather than copied onto every configured pair. Recovery is limited to history still available at the venue; the [ledger API](https://docs.bitfinex.com/reference/rest-auth-ledgers) currently documents six years. Existing recorded payments are not automatically reassigned to other instruments.
- There is no Bitfinex perpetual candles feed and no composite index. `index_price` stays NaN. Position mode is ONEWAY only. The local public-connection limiter does not coordinate other processes. Private account paths were not validated with live keys.
